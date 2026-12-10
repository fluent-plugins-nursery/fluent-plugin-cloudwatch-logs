require 'date'
require 'time'
require 'fluent/plugin/input'
require 'fluent/plugin/parser'
require 'fluent/plugin/buffer'

module Fluent::Plugin
  class CloudwatchLogsInput < Input
    Fluent::Plugin.register_input('cloudwatch_logs', self)

    helpers :parser, :thread, :compat_parameters, :storage

    DEFAULT_STORAGE_TYPE = 'local'

    # Raised when the plugin stops while it waits for room in an output buffer.
    class EmitInterrupted < StandardError; end

    config_param :aws_key_id, :string, default: nil, secret: true
    config_param :aws_sec_key, :string, default: nil, secret: true
    config_param :aws_use_sts, :bool, default: false
    config_param :aws_sts_role_arn, :string, default: nil
    config_param :aws_sts_session_name, :string, default: 'fluentd'
    config_param :aws_sts_external_id, :string, default: nil
    config_param :aws_sts_policy, :string, default: nil
    config_param :aws_sts_duration_seconds, :time, default: nil
    config_param :aws_sts_endpoint_url, :string, default: nil
    config_param :aws_use_instance_profile, :bool, default: false
    config_param :aws_ecs_authentication, :bool, default: false
    config_param :aws_profile, :string, default: 'default'
    config_param :region, :string, default: nil
    config_param :endpoint, :string, default: nil
    config_param :ssl_verify_peer, :bool, :default => true
    config_param :tag, :string
    config_param :log_group_name, :string
    config_param :add_log_group_name, :bool, default: false
    config_param :log_group_name_key, :string, default: 'log_group'
    config_param :use_log_group_name_prefix, :bool, default: false
    config_param :log_stream_name, :string, default: nil
    config_param :use_log_stream_name_prefix, :bool, default: false
    config_param :state_file, :string, default: nil,
                 deprecated: "Use <storage> instead."
    config_param :fetch_interval, :time, default: 60
    config_param :http_proxy, :string, default: nil
    config_param :json_handler, :enum, list: [:yajl, :json], default: :json # NOTE: Contains yajl for backward compatibility
    config_param :use_todays_log_stream, :bool, default: false
    config_param :use_aws_timestamp, :bool, default: false
    config_param :start_time, :string, default: nil
    config_param :end_time, :string, default: nil
    config_param :time_range_format, :string, default: "%Y-%m-%d %H:%M:%S"
    config_param :throttling_retry_seconds, :time, default: nil
    config_param :include_metadata, :bool, default: false
    config_section :web_identity_credentials, multi: false do
      config_param :role_arn, :string
      config_param :role_session_name, :string
      config_param :web_identity_token_file, :string, default: nil #required
      config_param :policy, :string, default: nil
      config_param :duration_seconds, :time, default: nil
    end

    config_section :parse do
      config_set_default :@type, 'none'
    end

    config_section :storage do
      config_set_default :usage, 'store_next_tokens'
      config_set_default :@type, DEFAULT_STORAGE_TYPE
      config_set_default :persistent, false
    end

    def initialize
      super

      @parser = nil
      require 'aws-sdk-cloudwatchlogs'
    end

    def configure(conf)
      compat_parameters_convert(conf, :parser)
      super
      configure_parser(conf)

      @start_time = (Time.strptime(@start_time, @time_range_format).to_f * 1000).floor if @start_time
      @end_time = (Time.strptime(@end_time, @time_range_format).to_f * 1000).floor if @end_time
      if @start_time && @end_time && (@end_time < @start_time)
        raise Fluent::ConfigError, "end_time(#{@end_time}) should be greater than start_time(#{@start_time})."
      end
      @next_token_storage = storage_create(usage: 'store_next_tokens', conf: config, default_type: DEFAULT_STORAGE_TYPE)
    end

    def start
      super
      options = {}
      options[:region] = @region if @region
      options[:endpoint] = @endpoint if @endpoint
      options[:ssl_verify_peer] = @ssl_verify_peer
      options[:http_proxy] = @http_proxy if @http_proxy

      if @aws_use_sts
        Aws.config[:region] = options[:region]
        credentials_options = {
          role_arn: @aws_sts_role_arn,
          role_session_name: @aws_sts_session_name,
          external_id: @aws_sts_external_id,
          policy: @aws_sts_policy,
          duration_seconds: @aws_sts_duration_seconds
        }
        credentials_options[:sts_endpoint_url] = @aws_sts_endpoint_url if @aws_sts_endpoint_url
        if @region and @aws_sts_endpoint_url
          credentials_options[:client] = Aws::STS::Client.new(:region => @region, endpoint: @aws_sts_endpoint_url)
        elsif @region
          credentials_options[:client] = Aws::STS::Client.new(:region => @region)
        end
        options[:credentials] = Aws::AssumeRoleCredentials.new(credentials_options)
      elsif @web_identity_credentials
        c = @web_identity_credentials
        credentials_options = {}
        credentials_options[:role_arn] = c.role_arn
        credentials_options[:role_session_name] = c.role_session_name
        credentials_options[:web_identity_token_file] = c.web_identity_token_file
        credentials_options[:policy] = c.policy if c.policy
        credentials_options[:duration_seconds] = c.duration_seconds if c.duration_seconds
        if @region
          credentials_options[:client] = Aws::STS::Client.new(:region => @region)
        end
        options[:credentials] = Aws::AssumeRoleWebIdentityCredentials.new(credentials_options)
      elsif @aws_ecs_authentication
        # collect AWS credential from ECS relative uri ENV variable
        aws_container_credentials_relative_uri = ENV["AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"]
        options[:credentials] = Aws::ECSCredentials.new({credential_path: aws_container_credentials_relative_uri}).credentials
      elsif @aws_key_id && @aws_sec_key
        # Use AWS id and key if supplied
        options[:credentials] = Aws::Credentials.new(@aws_key_id, @aws_sec_key) if @aws_key_id && @aws_sec_key
      elsif @aws_use_instance_profile
        # Use an EC2 instance profile
        options[:credentials] = Aws::InstanceProfileCredentials.new()
      else
        # Default to looking for a Credentials file
        options[:credentials] = Aws::SharedCredentials.new(:profile_name => @aws_profile)
      end

      @logs = Aws::CloudWatchLogs::Client.new(options)

      @finished = false
      thread_create(:in_cloudwatch_logs_runner, &method(:run))

      # Only check for deprecated json_handler
      case @json_handler
      when :yajl
        log.info "json_handler 'yajl' is deprecated. Please use 'json' instead."
      end
    end

    # Fluentd calls stop on every plugin before it shuts any of them down.
    # Mark finished here so a BufferOverflowError wait does not retry after
    # stop (and so EmitInterrupted leaves the fetch loop before other streams
    # are read while the router is being cleared).
    def stop
      @finished = true
      super
    end

    def shutdown
      @finished = true
      super
    end

    # No private for testing
    def state_key_for(log_stream_name, log_group_name = nil)
      if log_group_name && log_stream_name
        "#{@state_file}_#{log_group_name.gsub(File::SEPARATOR, '-')}_#{log_stream_name.gsub(File::SEPARATOR, '-')}"
      elsif log_stream_name
        "#{@state_file}_#{log_stream_name.gsub(File::SEPARATOR, '-')}"
      else
        @state_file
      end
    end

    private
    def configure_parser(conf)
      if conf['format']
        @parser = parser_create
      elsif parser_config = conf.elements('parse').first
        @parser = parser_create(conf: parser_config)
      end
    end

    def migrate_state_file_to_storage(log_stream_name)
      @next_token_storage.put(:"#{state_key_for(log_stream_name)}", File.read(state_key_for(log_stream_name)).chomp)
      File.delete(state_key_for(log_stream_name))
    end

    def next_token(log_stream_name, log_group_name = nil)
      if @next_token_storage.persistent && File.exist?(state_key_for(log_stream_name))
        migrate_state_file_to_storage(log_stream_name)
      end
      @next_token_storage.get(:"#{state_key_for(log_stream_name, log_group_name)}")
    end

    def store_next_token(token, log_stream_name = nil, log_group_name = nil)
      @next_token_storage.put(:"#{state_key_for(log_stream_name, log_group_name)}", token)
    end

    def run
      @next_fetch_time = Time.now

      until @finished
        if Time.now > @next_fetch_time
          @next_fetch_time += @fetch_interval

          begin
            if @use_log_group_name_prefix
              log_group_names = describe_log_groups(@log_group_name).map{|log_group|
                log_group.log_group_name
              }
            else
              log_group_names = [@log_group_name]
            end
            log_group_names.each do |log_group_name|
              if @use_log_stream_name_prefix || @use_todays_log_stream
                log_stream_name_prefix = @use_todays_log_stream ? get_todays_date : @log_stream_name
                begin
                  log_streams = describe_log_streams(log_stream_name_prefix, nil, nil, log_group_name)
                  log_streams.concat(describe_log_streams(get_yesterdays_date, nil, nil, log_group_name)) if @use_todays_log_stream
                  log_streams.each do |log_stream|
                    log_stream_name = log_stream.log_stream_name
                    get_events(log_group_name, log_stream_name) do |events|
                      metadata = if @include_metadata
                                   {
                                     # Dup the names so a filter that changes them
                                     # in place does not change the storage key.
                                     "log_stream_name" => log_stream_name.dup,
                                     "log_group_name" => log_group_name.dup
                                   }
                                 else
                                   {}
                                 end
                      events.each do |event|
                        emit(log_group_name, log_stream_name, event, metadata)
                      end
                    end
                  end
                rescue Aws::CloudWatchLogs::Errors::ResourceNotFoundException
                  log.warn "'#{@log_stream_name}' prefixed log stream(s) are not found"
                  next
                end
              else
                get_events(log_group_name, @log_stream_name) do |events|
                  metadata = if @include_metadata
                               {
                                 # Dup the names so a filter that changes them
                                 # in place does not change the storage key.
                                 "log_stream_name" => @log_stream_name.dup,
                                 "log_group_name" => log_group_name.dup
                               }
                             else
                               {}
                             end
                  events.each do |event|
                    emit(log_group_name, log_stream_name, event, metadata)
                  end
                end
              end
            end
          rescue EmitInterrupted
            log.warn "stopped before emitting all events of the response. The next token for a request that already had a token or a time range is not stored, so a persistent <storage> reads those events again at the next start."
            break
          end
        end
        sleep 1
      end
    end

    def emit(group, stream, event, metadata)
      if @parser
        # Collect the records first, so that a message that fails to parse
        # emits none of its records and goes to the error stream once.
        parsed = []
        begin
          # The parser yields nil when the message does not match, for
          # example a regexp that does not match the line.
          @parser.parse(event.message) {|time,record| parsed << [time, record] unless record.nil? }
        rescue => error
          # An error here would end the runner thread and the whole worker,
          # e.g. a time that does not match time_format.
          log.warn "failed to parse event.message", error: error
          router.emit_error_event(@tag, (event.timestamp / 1000).floor, { "message" => event.message }, error)
          return
        end
        parsed.each {|time,record|
          # The parser gives a nil time when the message has no time and
          # estimate_current_event is false, so use the time of the event.
          time ||= Fluent::EventTime.new(event.timestamp / 1000)
          if @use_aws_timestamp
            time = (event.timestamp / 1000).floor
          end
          if @add_log_group_name
            record[@log_group_name_key] = group
          end
          unless metadata.empty?
            # Each event gets its own copy, so that a filter changing the
            # metadata of one event does not change the other events.
            record.merge!("metadata" => metadata.dup)
          end
          emit_record(time, record)
        }
      else
        time = (event.timestamp / 1000).floor
        begin
          record = JSON.parse(event.message, allow_duplicate_key: true)
        rescue JSON::ParserError => error # Catch parser errors
          log.error "Invalid JSON encountered while parsing event.message"
          router.emit_error_event(@tag, time, { message: event.message }, error)
          return
        end
        # A JSON value such as null, 42 or [1,2] is valid JSON but not a
        # record, so handle it like invalid JSON.
        unless record.is_a?(Hash)
          log.error "event.message is not a JSON object"
          router.emit_error_event(@tag, time, { "message" => event.message }, TypeError.new("event.message is not a JSON object: #{record.class}"))
          return
        end
        if @add_log_group_name
          record[@log_group_name_key] = group
        end
        unless metadata.empty?
          # Each event gets its own copy, so that a filter changing the
          # metadata of one event does not change the other events.
          record.merge!("metadata" => metadata.dup)
        end
        emit_record(time, record)
      end
    end

    # Without <label @ERROR>, Fluentd raises the error of an output back to
    # the input. Log it and go on with the next event, as in_syslog does,
    # instead of ending the runner thread and the whole worker.
    #
    # An event that a full buffer rejects (BufferOverflowError) is not skipped.
    # Wait for room in the buffer and emit a fresh deep copy again, so that
    # the event is not lost, filters do not see a record they already changed,
    # and the events after it keep their order. When <parse> yields several
    # records from one message, each record is emitted on its own, so only
    # the rejected record is retried.
    def emit_record(time, record)
      router.emit(@tag, time, deep_copy_record(record))
    rescue Fluent::Plugin::Buffer::BufferOverflowError => error
      raise EmitInterrupted if @finished

      log.warn "buffer overflow while emitting an event. Waiting 1 second to emit it again.", error: error, tag: @tag
      sleep 1
      # Fluentd may call stop/shutdown while we wait. Check again before
      # retry so a late emit does not store a token after the plugin stops.
      raise EmitInterrupted if @finished
      retry
    rescue => error
      log.error "failed to emit an event", error: error, tag: @tag
    end

    # Nested values need their own copies: a shallow Hash#dup still shares
    # nested Hashes and Strings that filters may change in place. Hashes,
    # Arrays, Strings and Times are copied; other values are shared. Hash#dup
    # keeps the class, default value and default proc, and an object that
    # appears twice in a record is copied once.
    def deep_copy_record(value, copies = {}.compare_by_identity)
      return copies[value] if copies.key?(value)

      case value
      when Hash
        copy = copies[value] = value.dup
        if !value.default_proc && !value.default.nil?
          copy.default = deep_copy_record(value.default, copies)
        end
        copy.transform_values! {|v| deep_copy_record(v, copies) }
      when Array
        copy = copies[value] = value.dup
        copy.map! {|v| deep_copy_record(v, copies) }
      when String, Time
        copies[value] = value.dup
      else
        value
      end
    end

    def get_events(log_group_name, log_stream_name)
      log_next_token, response = throttling_handler('get_log_events') do
        request = {
          log_group_name: log_group_name,
          log_stream_name: log_stream_name
        }
        request.merge!(start_time: @start_time) if @start_time
        request.merge!(end_time: @end_time) if @end_time
        if @use_log_group_name_prefix
          log_next_token = next_token(log_stream_name, log_group_name)
        else
          log_next_token = next_token(log_stream_name)
        end
        request[:next_token] = log_next_token if !log_next_token.nil? && !log_next_token.empty?
        request[:start_from_head] = true if read_from_head?(log_next_token)
        [log_next_token, @logs.get_log_events(request)]
      end

      # Without a prior token or time range, GetLogEvents returns the newest
      # events. Store that page's next token before emit (as before), so a
      # restart continues after this page instead of asking for the newest
      # events again and skipping what arrived in between. The rejected part
      # of this first page can still be lost on a stop, as on master.
      #
      # With a token or a time range, store the next token only after the
      # events are emitted, so a stop while the buffer is full does not skip
      # the events that were not emitted.
      store_token_before_emit = !read_from_head?(log_next_token)
      if store_token_before_emit && valid_next_token(log_next_token, response.next_forward_token)
        if @use_log_group_name_prefix
          store_next_token(response.next_forward_token, log_stream_name, log_group_name)
        else
          store_next_token(response.next_forward_token, log_stream_name)
        end
      end

      yield response.events

      unless store_token_before_emit
        if valid_next_token(log_next_token, response.next_forward_token)
          if @use_log_group_name_prefix
            store_next_token(response.next_forward_token, log_stream_name, log_group_name)
          else
            store_next_token(response.next_forward_token, log_stream_name)
          end
        end
      end
    end

    def read_from_head?(next_token)
      (!next_token.nil? && !next_token.empty?) || @start_time || @end_time
    end

    def describe_log_streams(log_stream_name_prefix, log_streams = nil, next_token = nil, log_group_name=nil)
      throttling_handler('describe_log_streams') do
        request = {
          log_group_name: log_group_name != nil ? log_group_name : @log_group_name
        }
        request[:next_token] = next_token if next_token
        request[:log_stream_name_prefix] = log_stream_name_prefix if log_stream_name_prefix
        response = @logs.describe_log_streams(request)
        if log_streams
          log_streams.concat(response.log_streams)
        else
          log_streams = response.log_streams
        end
        if response.next_token
          log_streams = describe_log_streams(log_stream_name_prefix, log_streams, response.next_token, log_group_name)
        end
        log_streams
      end
    end

    def throttling_handler(method_name)
      yield
    rescue Aws::CloudWatchLogs::Errors::ThrottlingException => err
      if throttling_retry_seconds
        log.warn "ThrottlingException #{method_name}. Waiting #{throttling_retry_seconds} seconds to retry."
        sleep throttling_retry_seconds

        throttling_handler(method_name) { yield }
      else
        raise err
      end
    end

    def describe_log_groups(log_group_name_prefix, log_groups = nil, next_token = nil)
      request = {
        log_group_name_prefix: log_group_name_prefix
      }
      request[:next_token] = next_token if next_token
      response = @logs.describe_log_groups(request)
      if log_groups
        log_groups.concat(response.log_groups)
      else
        log_groups = response.log_groups
      end
      if response.next_token
        log_groups = describe_log_groups(log_group_name_prefix, log_groups, response.next_token)
      end
      log_groups
    end

    def valid_next_token(prev_token, next_token)
      next_token && prev_token != next_token.chomp
    end

    def get_todays_date
      Date.today.strftime("%Y/%m/%d")
    end

    def get_yesterdays_date
      (Date.today - 1).strftime("%Y/%m/%d")
    end
  end
end
