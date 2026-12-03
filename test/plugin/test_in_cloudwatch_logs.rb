require 'test_helper'
require 'fluent/test/driver/input'
require 'fluent/test/helpers'
require 'date'
require 'tmpdir'
require 'fluent/plugin/in_cloudwatch_logs'
require 'ostruct'

class CloudwatchLogsInputTest < Test::Unit::TestCase
  include CloudwatchLogsTestHelper
  include Fluent::Test::Helpers

  def setup
    Fluent::Test.setup
  end

  sub_test_case "configure" do
    def test_configure
      d = create_driver(<<-EOC)
        @type cloudwatch_logs
        aws_key_id test_id
        aws_sec_key test_key
        region us-east-1
        tag test
        log_group_name group
        log_stream_name stream
        use_log_stream_name_prefix true
        state_file /tmp/state
        use_aws_timestamp true
        start_time "2019-06-18 00:00:00Z"
        end_time "2020-01-18 00:00:00Z"
        time_range_format "%Y-%m-%d %H:%M:%S%z"
        throttling_retry_seconds 30
      EOC

      assert_equal('test_id', d.instance.aws_key_id)
      assert_equal('test_key', d.instance.aws_sec_key)
      assert_equal('us-east-1', d.instance.region)
      assert_equal('test', d.instance.tag)
      assert_equal('group', d.instance.log_group_name)
      assert_equal('stream', d.instance.log_stream_name)
      assert_equal(true, d.instance.use_log_stream_name_prefix)
      assert_equal('/tmp/state', d.instance.state_file)
      assert_equal(:json, d.instance.json_handler)
      assert_equal(true, d.instance.use_aws_timestamp)
      assert_equal(1560816000000, d.instance.start_time)
      assert_equal(1579305600000, d.instance.end_time)
      assert_equal("%Y-%m-%d %H:%M:%S%z", d.instance.time_range_format)
      assert_equal(30, d.instance.throttling_retry_seconds)
    end

    test 'invalid time range' do
      assert_raise(Fluent::ConfigError) do
        create_driver(<<-EOC)
          @type cloudwatch_logs
          aws_key_id test_id
          aws_sec_key test_key
          region us-east-1
          tag test
          log_group_name group
          log_stream_name stream
          use_log_stream_name_prefix true
          state_file /tmp/state
          use_aws_timestamp true
          start_time "2019-06-18 00:00:00Z"
          end_time "2019-01-18 00:00:00Z"
          time_range_format "%Y-%m-%d %H:%M:%S%z"
        EOC
      end
    end
  end

  sub_test_case "real world" do
    def setup
      omit if ENV["CI"] == "true"
    end

    def teardown
      return if ENV["CI"] == "true"

      clear_log_group
    end

    def test_emit
      create_log_stream

      time_ms = (Time.now.to_f * 1000).floor
      put_log_events([
        {timestamp: time_ms, message: '{"cloudwatch":"logs1"}'},
        {timestamp: time_ms, message: '{"cloudwatch":"logs2"}'},
      ])

      sleep 5

      d = create_driver
      d.run(expect_emits: 2, timeout: 5)

      emits = d.events
      assert_equal(2, emits.size)
      assert_equal(['test', (time_ms / 1000).floor, {'cloudwatch' => 'logs1'}], emits[0])
      assert_equal(['test', (time_ms / 1000).floor, {'cloudwatch' => 'logs2'}], emits[1])
    end

    sub_test_case "use_log_group_name_prefix true" do
      test "emit" do
        set_log_group_name("fluent-plugin-cloudwatch-group-prefix-test-#{Time.now.to_f}")
        create_log_stream

        time_ms = (Time.now.to_f * 1000).floor
        put_log_events([
          {timestamp: time_ms, message: '{"cloudwatch":"logs1"}'},
          {timestamp: time_ms, message: '{"cloudwatch":"logs2"}'},
        ])

        sleep 5

        config = <<-EOC
          tag test
          @type cloudwatch_logs
          log_group_name fluent-plugin-cloudwatch-group-prefix-test
          use_log_group_name_prefix true
          log_stream_name #{log_stream_name}
          state_file /tmp/state
          fetch_interval 1
          #{aws_key_id}
          #{aws_sec_key}
          #{region}
          #{endpoint}
        EOC

        d = create_driver(config)
        d.run(expect_emits: 2, timeout: 5)

        emits = d.events
        assert_equal(2, emits.size)
        assert_equal(['test', (time_ms / 1000).floor, {'cloudwatch' => 'logs1'}], emits[0])
        assert_equal(['test', (time_ms / 1000).floor, {'cloudwatch' => 'logs2'}], emits[1])
      end

      test "emit with add_log_group_name" do
        set_log_group_name("fluent-plugin-cloudwatch-add-log-group-#{Time.now.to_f}")
        create_log_stream

        time_ms = (Time.now.to_f * 1000).floor
        put_log_events([
          {timestamp: time_ms, message: '{"cloudwatch":"logs1"}'},
          {timestamp: time_ms, message: '{"cloudwatch":"logs2"}'},
        ])

        sleep 5

        log_group_name_key = 'log_group_key'
        config = <<-EOC
          tag test
          @type cloudwatch_logs
          log_group_name fluent-plugin-cloudwatch-add-log-group
          use_log_group_name_prefix true
          add_log_group_name true
          log_group_name_key #{log_group_name_key}
          log_stream_name #{log_stream_name}
          state_file /tmp/state
          fetch_interval 1
          #{aws_key_id}
          #{aws_sec_key}
          #{region}
          #{endpoint}
        EOC

        d = create_driver(config)
        d.run(expect_emits: 2, timeout: 5)

        emits = d.events
        assert_equal(2, emits.size)
        assert_true emits[0][2].has_key?(log_group_name_key)
        emits[0][2].delete(log_group_name_key)
        assert_equal(['test', (time_ms / 1000).floor, {'cloudwatch' => 'logs1'}], emits[0])
        assert_true emits[1][2].has_key?(log_group_name_key)
        emits[1][2].delete(log_group_name_key)
        assert_equal(['test', (time_ms / 1000).floor, {'cloudwatch' => 'logs2'}], emits[1])
      end

      test "emit with add_log_group_name and <parse> csv" do
        cloudwatch_config = {'tag' => "test",
                             '@type' => 'cloudwatch_logs',
                             'log_group_name' => "fluent-plugin-cloudwatch-with-csv-format",
                             'log_stream_name' => "#{log_stream_name}",
                             'use_log_group_name_prefix' => true,
                            }
        cloudwatch_config = cloudwatch_config.merge!(config_elementify(aws_key_id)) if ENV['aws_key_id']
        cloudwatch_config = cloudwatch_config.merge!(config_elementify(aws_sec_key)) if ENV['aws_sec_key']
        cloudwatch_config = cloudwatch_config.merge!(config_elementify(region)) if ENV['region']
        cloudwatch_config = cloudwatch_config.merge!(config_elementify(endpoint)) if ENV['endpoint']

        csv_format_config = config_element('ROOT', '', cloudwatch_config, [
                                             config_element('parse', '', {'@type' => 'csv',
                                                                          'keys' => 'time,message',
                                                                          'time_key' => 'time'}),
                                             config_element('storage', '', {'@type' => 'local',
                                                                            'path' => '/tmp/state'})
                                           ])
        log_group_name = "fluent-plugin-cloudwatch-with-csv-format-#{Time.now.to_f}"
        set_log_group_name(log_group_name)
        create_log_stream

        time_ms = (Time.now.to_f * 1000).floor
        log_time_ms = time_ms - 10000
        put_log_events([
          {timestamp: time_ms, message: Time.at(log_time_ms/1000.floor).to_s + ",Cloudwatch non json logs1"},
          {timestamp: time_ms, message: Time.at(log_time_ms/1000.floor).to_s + ",Cloudwatch non json logs2"},
        ])

        sleep 5

        d = create_driver(csv_format_config)
        d.run(expect_emits: 2, timeout: 5)
        next_token = d.instance.instance_variable_get(:@next_token_storage)
        assert_true next_token.get(d.instance.state_key_for(log_stream_name, log_group_name)).is_a?(String)

        emits = d.events
        assert_equal(2, emits.size)
        assert_equal(['test', (log_time_ms / 1000).floor, {"message"=>"Cloudwatch non json logs1"}], emits[0])
        assert_equal(['test', (log_time_ms / 1000).floor, {"message"=>"Cloudwatch non json logs2"}], emits[1])
      end
    end

    def test_emit_with_metadata
      create_log_stream

      time_ms = (Time.now.to_f * 1000).floor
      put_log_events([
        {timestamp: time_ms, message: '{"cloudwatch":"logs1"}'},
        {timestamp: time_ms, message: '{"cloudwatch":"logs2"}'},
      ])

      sleep 5

      d = create_driver(default_config + %[include_metadata true])
      d.run(expect_emits: 2, timeout: 5)

      emits = d.events
      assert_true(emits[0][2].has_key?("metadata"))
      assert_true(emits[1][2].has_key?("metadata"))
      emits[0][2].delete_if {|k, v|
        k == "metadata"
      }
      emits[1][2].delete_if {|k, v|
        k == "metadata"
      }
      assert_equal(2, emits.size)
      assert_equal(['test', (time_ms / 1000).floor, {'cloudwatch' => 'logs1'}], emits[0])
      assert_equal(['test', (time_ms / 1000).floor, {'cloudwatch' => 'logs2'}], emits[1])
    end

    def test_emit_with_aws_timestamp
      create_log_stream

      time_ms = (Time.now.to_f * 1000).floor
      log_time_ms = time_ms - 10000
      put_log_events([
        {timestamp: time_ms, message: Time.at(log_time_ms/1000.floor).to_s + ",Cloudwatch non json logs1"},
        {timestamp: time_ms, message: Time.at(log_time_ms/1000.floor).to_s + ",Cloudwatch non json logs2"},
      ])

      sleep 5

      d = create_driver(csv_format_config_aws_timestamp)
      d.run(expect_emits: 2, timeout: 5)

      emits = d.events
      assert_equal(2, emits.size)
      assert_equal(['test', (time_ms / 1000).floor, {"message"=>"Cloudwatch non json logs1"}], emits[0])
      assert_equal(['test', (time_ms / 1000).floor, {"message"=>"Cloudwatch non json logs2"}], emits[1])
    end

    def test_emit_with_aws_timestamp_and_time_range
      create_log_stream

      time_ms = (Time.now.to_f * 1000).floor
      before_6h_time_ms = ((Time.now.to_f - 60*60*6) * 1000).floor
      log_time_ms = time_ms - 10000
      put_log_events([
        {timestamp: before_6h_time_ms, message: Time.at((before_6h_time_ms - 10000)/1000.floor).to_s + ",Cloudwatch non json logs1"},
        {timestamp: before_6h_time_ms, message: Time.at((before_6h_time_ms - 10000)/1000.floor).to_s + ",Cloudwatch non json logs2"},
        {timestamp: time_ms, message: Time.at(log_time_ms/1000.floor).to_s + ",Cloudwatch non json logs3"},
      ])

      sleep 5

      d = create_driver(csv_format_config_aws_timestamp + %[
        start_time #{Time.at(Time.now.to_f - 60*60*8).to_s}
        end_time #{Time.at(Time.now.to_f - 60*60*4).to_s}
        time_range_format "%Y-%m-%d %H:%M:%S %z"
      ])
      d.run(expect_emits: 2, timeout: 5)

      emits = d.events
      assert_equal(2, emits.size)
      assert_equal(['test', (before_6h_time_ms / 1000).floor, {"message"=>"Cloudwatch non json logs1"}], emits[0])
      assert_equal(['test', (before_6h_time_ms / 1000).floor, {"message"=>"Cloudwatch non json logs2"}], emits[1])
    end

    def test_emit_with_log_timestamp
      create_log_stream

      time_ms = (Time.now.to_f * 1000).floor
      log_time_ms = time_ms - 10000
      put_log_events([
        {timestamp: time_ms, message: Time.at(log_time_ms/1000.floor).to_s + ",Cloudwatch non json logs1"},
        {timestamp: time_ms, message: Time.at(log_time_ms/1000.floor).to_s + ",Cloudwatch non json logs2"},
      ])

      sleep 5

      d = create_driver(csv_format_config)
      d.run(expect_emits: 2, timeout: 5)

      emits = d.events
      assert_equal(2, emits.size)
      assert_equal(['test', (log_time_ms / 1000).floor, {"message"=>"Cloudwatch non json logs1"}], emits[0])
      assert_equal(['test', (log_time_ms / 1000).floor, {"message"=>"Cloudwatch non json logs2"}], emits[1])
    end

    test "emit with <parse> csv" do
      cloudwatch_config = {'tag' => "test",
                           '@type' => 'cloudwatch_logs',
                           'log_group_name' => "#{log_group_name}",
                           'log_stream_name' => "#{log_stream_name}",
                          }
      cloudwatch_config = cloudwatch_config.merge!(config_elementify(aws_key_id)) if ENV['aws_key_id']
      cloudwatch_config = cloudwatch_config.merge!(config_elementify(aws_sec_key)) if ENV['aws_sec_key']
      cloudwatch_config = cloudwatch_config.merge!(config_elementify(region)) if ENV['region']
      cloudwatch_config = cloudwatch_config.merge!(config_elementify(endpoint)) if ENV['endpoint']

      csv_format_config = config_element('ROOT', '', cloudwatch_config, [
                                           config_element('parse', '', {'@type' => 'csv',
                                                                        'keys' => 'time,message',
                                                                        'time_key' => 'time'}),
                                           config_element('storage', '', {'@type' => 'local',
                                                                          'path' => '/tmp/state'})
                                         ])
      create_log_stream

      time_ms = (Time.now.to_f * 1000).floor
      log_time_ms = time_ms - 10000
      put_log_events([
        {timestamp: time_ms, message: Time.at(log_time_ms/1000.floor).to_s + ",Cloudwatch non json logs1"},
        {timestamp: time_ms, message: Time.at(log_time_ms/1000.floor).to_s + ",Cloudwatch non json logs2"},
      ])

      sleep 5

      d = create_driver(csv_format_config)
      d.run(expect_emits: 2, timeout: 5)

      emits = d.events
      assert_equal(2, emits.size)
      assert_equal(['test', (log_time_ms / 1000).floor, {"message"=>"Cloudwatch non json logs1"}], emits[0])
      assert_equal(['test', (log_time_ms / 1000).floor, {"message"=>"Cloudwatch non json logs2"}], emits[1])
    end

    test "emit with <parse> csv with metadata" do
      cloudwatch_config = {'tag' => "test",
                           '@type' => 'cloudwatch_logs',
                           'log_group_name' => "#{log_group_name}",
                           'log_stream_name' => "#{log_stream_name}",
                           'include_metadata' => true,
                          }
      cloudwatch_config = cloudwatch_config.merge!(config_elementify(aws_key_id)) if ENV['aws_key_id']
      cloudwatch_config = cloudwatch_config.merge!(config_elementify(aws_sec_key)) if ENV['aws_sec_key']
      cloudwatch_config = cloudwatch_config.merge!(config_elementify(region)) if ENV['region']
      cloudwatch_config = cloudwatch_config.merge!(config_elementify(endpoint)) if ENV['endpoint']

      csv_format_config = config_element('ROOT', '', cloudwatch_config, [
                                           config_element('parse', '', {'@type' => 'csv',
                                                                        'keys' => 'time,message',
                                                                        'time_key' => 'time'}),
                                           config_element('storage', '', {'@type' => 'local',
                                                                          'path' => '/tmp/state'})

                                         ])
      create_log_stream

      time_ms = (Time.now.to_f * 1000).floor
      log_time_ms = time_ms - 10000
      put_log_events([
        {timestamp: time_ms, message: Time.at(log_time_ms/1000.floor).to_s + ",Cloudwatch non json logs1"},
        {timestamp: time_ms, message: Time.at(log_time_ms/1000.floor).to_s + ",Cloudwatch non json logs2"},
      ])

      sleep 5

      d = create_driver(csv_format_config)
      d.run(expect_emits: 2, timeout: 5)

      emits = d.events
      assert_true(emits[0][2].has_key?("metadata"))
      assert_true(emits[1][2].has_key?("metadata"))
      emits[0][2].delete_if {|k, v|
        k == "metadata"
      }
      emits[1][2].delete_if {|k, v|
        k == "metadata"
      }
      assert_equal(2, emits.size)
      assert_equal(['test', (log_time_ms / 1000).floor, {"message"=>"Cloudwatch non json logs1"}], emits[0])
      assert_equal(['test', (log_time_ms / 1000).floor, {"message"=>"Cloudwatch non json logs2"}], emits[1])
    end

    def test_emit_width_format
      create_log_stream

      time_ms = (Time.now.to_f * 1000).floor
      put_log_events([
        {timestamp: time_ms, message: 'logs1'},
        {timestamp: time_ms, message: 'logs2'},
      ])

      sleep 5

      d = create_driver(<<-EOC)
      tag test
      @type cloudwatch_logs
      log_group_name #{log_group_name}
      log_stream_name #{log_stream_name}
      state_file /tmp/state
      format /^(?<cloudwatch>[^ ]*)?/
      #{aws_key_id}
      #{aws_sec_key}
      #{region}
      #{endpoint}
    EOC

      d.run(expect_emits: 2, timeout: 5)

      emits = d.events
      assert_equal(2, emits.size)
      assert_equal('test', emits[0][0])
      assert_in_delta((time_ms / 1000).floor, emits[0][1], 10)
      assert_equal({'cloudwatch' => 'logs1'}, emits[0][2])
      assert_equal('test', emits[1][0])
      assert_in_delta((time_ms / 1000).floor, emits[1][1], 10)
      assert_equal({'cloudwatch' => 'logs2'}, emits[1][2])
    end

    test "emit with <parse> regexp" do
      cloudwatch_config = {'tag' => "test",
                           '@type' => 'cloudwatch_logs',
                           'log_group_name' => "#{log_group_name}",
                           'log_stream_name' => "#{log_stream_name}",
                          }
      cloudwatch_config = cloudwatch_config.merge!(config_elementify(aws_key_id)) if ENV['aws_key_id']
      cloudwatch_config = cloudwatch_config.merge!(config_elementify(aws_sec_key)) if ENV['aws_sec_key']
      cloudwatch_config = cloudwatch_config.merge!(config_elementify(region)) if ENV['region']
      cloudwatch_config = cloudwatch_config.merge!(config_elementify(endpoint)) if ENV['endpoint']

      regex_format_config = config_element('ROOT', '', cloudwatch_config, [
                                           config_element('parse', '', {'@type' => 'regexp',
                                                                        'expression' => "/^(?<cloudwatch>[^ ]*)?/",
                                                                       }),
                                           config_element('storage', '', {'@type' => 'local',
                                                                          'path' => '/tmp/state'})
                                         ])
      create_log_stream

      time_ms = (Time.now.to_f * 1000).floor
      put_log_events([
        {timestamp: time_ms, message: 'logs1'},
        {timestamp: time_ms, message: 'logs2'},
      ])

      sleep 5

      d = create_driver(regex_format_config)

      d.run(expect_emits: 2, timeout: 5)

      emits = d.events
      assert_equal(2, emits.size)
      assert_equal('test', emits[0][0])
      assert_in_delta((time_ms / 1000).floor, emits[0][1], 10)
      assert_equal({'cloudwatch' => 'logs1'}, emits[0][2])
      assert_equal('test', emits[1][0])
      assert_in_delta((time_ms / 1000).floor, emits[1][1], 10)
      assert_equal({'cloudwatch' => 'logs2'}, emits[1][2])
    end

    def test_emit_with_prefix
      new_log_stream("testprefix")
      create_log_stream

      time_ms = (Time.now.to_f * 1000).floor
      put_log_events([
        {timestamp: time_ms + 1000, message: '{"cloudwatch":"logs1"}'},
        {timestamp: time_ms + 2000, message: '{"cloudwatch":"logs2"}'},
      ])

      new_log_stream("testprefix")
      create_log_stream
      put_log_events([
        {timestamp: time_ms + 3000, message: '{"cloudwatch":"logs3"}'},
        {timestamp: time_ms + 4000, message: '{"cloudwatch":"logs4"}'},
      ])

      sleep 5

      d = create_driver(<<-EOC)
      tag test
      @type cloudwatch_logs
      log_group_name #{log_group_name}
      log_stream_name testprefix
      use_log_stream_name_prefix true
      state_file /tmp/state
      #{aws_key_id}
      #{aws_sec_key}
      #{region}
      #{endpoint}
    EOC
      d.run(expect_emits: 4, timeout: 5)

      emits = d.events
      assert_equal(4, emits.size)
      assert_true(emits.include? ['test', ((time_ms + 1000) / 1000).floor, {'cloudwatch' => 'logs1'}])
      assert_true(emits.include? ['test', ((time_ms + 2000) / 1000).floor, {'cloudwatch' => 'logs2'}])
      assert_true(emits.include? ['test', ((time_ms + 3000) / 1000).floor, {'cloudwatch' => 'logs3'}])
      assert_true(emits.include? ['test', ((time_ms + 4000) / 1000).floor, {'cloudwatch' => 'logs4'}])
    end

    def test_emit_with_todays_log_stream
      new_log_stream("testprefix")
      create_log_stream

      today = DateTime.now.strftime("%Y/%m/%d")
      yesterday = (Date.today - 1).strftime("%Y/%m/%d")
      tomorrow = (Date.today + 1).strftime("%Y/%m/%d")


      time_ms = (Time.now.to_f * 1000).floor
      put_log_events([
        {timestamp: time_ms + 1000, message: '{"cloudwatch":"logs1"}'},
        {timestamp: time_ms + 2000, message: '{"cloudwatch":"logs2"}'},
      ])

      new_log_stream(today)
      create_log_stream
      put_log_events([
        {timestamp: time_ms + 3000, message: '{"cloudwatch":"logs3"}'},
        {timestamp: time_ms + 4000, message: '{"cloudwatch":"logs4"}'},
      ])

      new_log_stream(yesterday)
      create_log_stream
      put_log_events([
        {timestamp: time_ms + 5000, message: '{"cloudwatch":"logs5"}'},
        {timestamp: time_ms + 6000, message: '{"cloudwatch":"logs6"}'},
      ])

      new_log_stream(tomorrow)
      create_log_stream
      put_log_events([
        {timestamp: time_ms + 7000, message: '{"cloudwatch":"logs7"}'},
        {timestamp: time_ms + 8000, message: '{"cloudwatch":"logs8"}'},
      ])

      new_log_stream(today)
      create_log_stream
      put_log_events([
        {timestamp: time_ms + 9000, message: '{"cloudwatch":"logs9"}'},
        {timestamp: time_ms + 10000, message: '{"cloudwatch":"logs10"}'},
      ])

      new_log_stream(yesterday)
      create_log_stream
      put_log_events([
        {timestamp: time_ms + 11000, message: '{"cloudwatch":"logs11"}'},
        {timestamp: time_ms + 12000, message: '{"cloudwatch":"logs12"}'},
      ])

      sleep 15

      d = create_driver(<<-EOC)
      tag test
      @type cloudwatch_logs
      log_group_name #{log_group_name}
      use_todays_log_stream true
      state_file /tmp/state
      #{aws_key_id}
      #{aws_sec_key}
      #{region}
      #{endpoint}
    EOC
      d.run(expect_emits: 8, timeout: 15)

      emits = d.events
      assert_equal(8, emits.size)
      assert_false(emits.include? ['test', ((time_ms + 1000) / 1000).floor, {'cloudwatch' => 'logs1'}])
      assert_false(emits.include? ['test', ((time_ms + 2000) / 1000).floor, {'cloudwatch' => 'logs2'}])
      assert_true(emits.include? ['test', ((time_ms + 3000) / 1000).floor, {'cloudwatch' => 'logs3'}])
      assert_true(emits.include? ['test', ((time_ms + 4000) / 1000).floor, {'cloudwatch' => 'logs4'}])
      assert_true(emits.include? ['test', ((time_ms + 5000) / 1000).floor, {'cloudwatch' => 'logs5'}])
      assert_true(emits.include? ['test', ((time_ms + 6000) / 1000).floor, {'cloudwatch' => 'logs6'}])
      assert_false(emits.include? ['test', ((time_ms + 7000) / 1000).floor, {'cloudwatch' => 'logs7'}])
      assert_false(emits.include? ['test', ((time_ms + 8000) / 1000).floor, {'cloudwatch' => 'logs8'}])
      assert_true(emits.include? ['test', ((time_ms + 9000) / 1000).floor, {'cloudwatch' => 'logs9'}])
      assert_true(emits.include? ['test', ((time_ms + 10000) / 1000).floor, {'cloudwatch' => 'logs10'}])
      assert_true(emits.include? ['test', ((time_ms + 11000) / 1000).floor, {'cloudwatch' => 'logs11'}])
      assert_true(emits.include? ['test', ((time_ms + 12000) / 1000).floor, {'cloudwatch' => 'logs12'}])
    end
  end

  sub_test_case "stub responses" do
    setup do
      @client = Aws::CloudWatchLogs::Client.new(stub_responses: true)
      mock(Aws::CloudWatchLogs::Client).new(anything) do
        @client
      end
    end

    test "emit" do
      time_ms = (Time.now.to_f * 1000).floor
      log_stream = Aws::CloudWatchLogs::Types::LogStream.new(log_stream_name: "stream_name")
      @client.stub_responses(:describe_log_streams, { log_streams: [log_stream], next_token: nil })
      cloudwatch_logs_events = [
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: { cloudwatch: "logs1" }.to_json, ingestion_time: time_ms),
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: { cloudwatch: "logs2" }.to_json, ingestion_time: time_ms)
      ]
      @client.stub_responses(:get_log_events, { events: cloudwatch_logs_events, next_forward_token: nil })

      d = create_driver
      d.run(expect_emits: 2, timeout: 5)

      events = d.events
      assert_equal(2, events.size)
      assert_equal(["test", (time_ms / 1000), { "cloudwatch" => "logs1" }], events[0])
      assert_equal(["test", (time_ms / 1000), { "cloudwatch" => "logs2" }], events[1])
    end

    data("plain", "")
    data("add_log_group_name", "add_log_group_name true")
    data("include_metadata", "include_metadata true")
    test "send a JSON message that is not an object to the error stream" do |option|
      time_ms = (Time.now.to_f * 1000).floor
      log_stream = Aws::CloudWatchLogs::Types::LogStream.new(log_stream_name: "stream_name")
      @client.stub_responses(:describe_log_streams, { log_streams: [log_stream], next_token: nil })
      messages = ["null", "42", "[1,2]", '"text"', { cloudwatch: "logs1" }.to_json]
      cloudwatch_logs_events = messages.map do |message|
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: message, ingestion_time: time_ms)
      end
      @client.stub_responses(:get_log_events, [
        { events: cloudwatch_logs_events, next_forward_token: nil },
        { events: [], next_forward_token: nil }
      ])

      d = create_driver(default_config + option)
      d.run(expect_emits: 1, timeout: 5)

      assert_equal([["test", (time_ms / 1000), "logs1"]], d.events.map {|tag, time, record| [tag, time, record["cloudwatch"]] })
      assert_equal(["null", "42", "[1,2]", '"text"'], d.error_events.map {|_tag, _time, record| record["message"] })
    end

    test "emit with metadata of the matched log group when use_log_group_name_prefix is true" do
      time_ms = (Time.now.to_f * 1000).floor
      log_group = Aws::CloudWatchLogs::Types::LogGroup.new(log_group_name: "app-prod")
      @client.stub_responses(:describe_log_groups, { log_groups: [log_group], next_token: nil })
      cloudwatch_logs_events = [
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: { cloudwatch: "logs1" }.to_json, ingestion_time: time_ms),
      ]
      @client.stub_responses(:get_log_events, { events: cloudwatch_logs_events, next_forward_token: nil })

      d = create_driver(<<-EOC)
        tag test
        @type cloudwatch_logs
        log_group_name app-
        use_log_group_name_prefix true
        log_stream_name stream_name
        include_metadata true
        fetch_interval 1
        region us-east-1
      EOC
      d.run(expect_emits: 1, timeout: 5)

      expected_record = {
        "cloudwatch" => "logs1",
        "metadata" => { "log_stream_name" => "stream_name", "log_group_name" => "app-prod" },
      }
      assert_equal(["test", (time_ms / 1000), expected_record], d.events[0])
    end

    data("json", "")
    data("parser", "<parse>\n@type json\n</parse>")
    test "give each event its own metadata" do |parse|
      time_ms = (Time.now.to_f * 1000).floor
      cloudwatch_logs_events = (1..3).map do |i|
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: { n: i }.to_json, ingestion_time: time_ms)
      end
      @client.stub_responses(:get_log_events, [
        { events: cloudwatch_logs_events, next_forward_token: nil },
        { events: [], next_forward_token: nil }
      ])

      d = create_driver(<<-EOC)
        tag test
        @type cloudwatch_logs
        log_group_name group
        log_stream_name stream
        include_metadata true
        fetch_interval 1
        region us-east-1
        #{parse}
      EOC
      d.run(expect_emits: 3, timeout: 5)

      records = d.events.map {|_tag, _time, record| record }
      assert_equal(3, records.size)
      # What a filter such as record_transformer does to one event
      records[0]["metadata"].delete("log_stream_name")
      assert_equal(["stream", "stream"], records[1..].map {|record| record["metadata"]["log_stream_name"] })
    end

    test "emit with the event timestamp when the parser gives no time" do
      time_ms = 1763000000123
      cloudwatch_logs_events = [
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: "level=info msg=x", ingestion_time: time_ms),
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms + 2000, message: "level=info msg=y", ingestion_time: time_ms),
      ]
      @client.stub_responses(:get_log_events, [
        { events: cloudwatch_logs_events, next_forward_token: nil },
        { events: [], next_forward_token: nil }
      ])

      d = create_driver(<<-EOC)
        tag test
        @type cloudwatch_logs
        log_group_name group
        log_stream_name stream
        fetch_interval 1
        region us-east-1
        <parse>
          @type regexp
          expression /^level=(?<level>\\w+) msg=(?<msg>.*)$/
          estimate_current_event false
        </parse>
      EOC
      d.run(expect_emits: 2, timeout: 5)

      assert_equal([
        ["test", 1763000000, { "level" => "info", "msg" => "x" }],
        ["test", 1763000002, { "level" => "info", "msg" => "y" }],
      ], d.events)
      d.events.each {|_tag, time, _record| assert_instance_of(Fluent::EventTime, time) }
    end

    test "send a message the parser rejects to the error stream and emit the next one" do
      time_ms = 1763000000123
      cloudwatch_logs_events = [
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: "time=bad level=info msg=x", ingestion_time: time_ms),
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: "time=2026-11-13 level=info msg=ok", ingestion_time: time_ms),
      ]
      @client.stub_responses(:get_log_events, [
        { events: cloudwatch_logs_events, next_forward_token: nil },
        { events: [], next_forward_token: nil }
      ])

      d = create_driver(<<-EOC)
        tag test
        @type cloudwatch_logs
        log_group_name group
        log_stream_name stream
        fetch_interval 1
        region us-east-1
        <parse>
          @type regexp
          expression /^time=(?<time>\\S+) level=(?<level>\\w+) msg=(?<msg>.*)$/
          time_key time
          time_format %Y-%m-%d
        </parse>
      EOC
      d.run(expect_emits: 1, timeout: 5)

      assert_equal([{ "level" => "info", "msg" => "ok" }], d.events.map {|_tag, _time, record| record })
      assert_equal(["time=bad level=info msg=x"], d.error_events.map {|_tag, _time, record| record["message"] })
      assert_instance_of(Fluent::Plugin::Parser::ParserError, d.error_events[0][3])
    end

    test "send a message to the error stream without emitting a part of it when the parser fails in the middle" do
      time_ms = 1763000000123
      cloudwatch_logs_events = [
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: '[{"time":"2026-11-13","a":1},{"time":"bad","a":2}]', ingestion_time: time_ms),
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: '{"time":"2026-11-14","a":3}', ingestion_time: time_ms),
      ]
      @client.stub_responses(:get_log_events, [
        { events: cloudwatch_logs_events, next_forward_token: nil },
        { events: [], next_forward_token: nil }
      ])

      d = create_driver(<<-EOC)
        tag test
        @type cloudwatch_logs
        log_group_name group
        log_stream_name stream
        fetch_interval 1
        region us-east-1
        <parse>
          @type json
          time_key time
          time_format %Y-%m-%d
        </parse>
      EOC
      d.run(expect_emits: 1, timeout: 5)

      assert_equal([{ "a" => 3 }], d.events.map {|_tag, _time, record| record })
      assert_equal([cloudwatch_logs_events[0].message], d.error_events.map {|_tag, _time, record| record["message"] })
    end

    data("JSON::ParserError", [JSON::ParserError, ""])
    data("RuntimeError", [RuntimeError, ""])
    data("JSON::ParserError with <parse>", [JSON::ParserError, "<parse>\n@type json\njson_parser json\n</parse>"])
    data("RuntimeError with <parse>", [RuntimeError, "<parse>\n@type json\njson_parser json\n</parse>"])
    test "log an error raised back by an output and emit the next event" do |(error_class, parse)|
      time_ms = (Time.now.to_f * 1000).floor
      cloudwatch_logs_events = [
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: { cloudwatch: "logs1" }.to_json, ingestion_time: time_ms),
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: { cloudwatch: "logs2" }.to_json, ingestion_time: time_ms),
      ]
      @client.stub_responses(:get_log_events, [
        { events: cloudwatch_logs_events, next_forward_token: nil },
        { events: [], next_forward_token: nil }
      ])

      d = create_driver(default_config + parse)
      router = d.instance.router
      original_emit = router.method(:emit)
      stub(router).emit do |tag, time, record|
        raise error_class, "raised by the output" if record["cloudwatch"] == "logs1"
        original_emit.call(tag, time, record)
      end
      d.run(expect_emits: 1, timeout: 5)

      assert_equal(["logs2"], d.events.map {|_tag, _time, record| record["cloudwatch"] })
      assert_equal([], d.error_events)
      assert(d.logs.any? {|log| log.include?("failed to emit an event") && log.include?("raised by the output") })
      assert(d.logs.none? {|log| log.include?("Invalid JSON") })
    end

    test "emit an event again that a full output buffer rejects, and store the next token after it" do
      time_ms = (Time.now.to_f * 1000).floor
      cloudwatch_logs_events = [
        { timestamp: time_ms, message: { cloudwatch: "logs1" }.to_json, ingestion_time: time_ms },
        { timestamp: time_ms, message: { cloudwatch: "logs2" }.to_json, ingestion_time: time_ms },
      ]
      requested_tokens = []
      @client.stub_responses(:get_log_events, ->(context) {
        requested_tokens << context.params[:next_token]
        case context.params[:next_token]
        when "T0"
          { events: cloudwatch_logs_events, next_forward_token: "token1" }
        when "token1"
          { events: [], next_forward_token: "token1" }
        else
          { events: [], next_forward_token: "token0" }
        end
      })

      d = create_driver(default_config)
      storage = d.instance.instance_variable_get(:@next_token_storage)
      token_key = d.instance.state_key_for(log_stream_name)
      storage.put(token_key, "T0")
      router = d.instance.router
      original_emit = router.method(:emit)
      rejected = false
      token_when_rejected = :not_rejected
      stub(router).emit do |tag, time, record|
        if record["cloudwatch"] == "logs1" && !rejected
          rejected = true
          token_when_rejected = storage.get(token_key)
          raise Fluent::Plugin::Buffer::BufferOverflowError, "buffer space has too many data"
        end
        original_emit.call(tag, time, record)
      end
      d.run(timeout: 10) do
        deadline = Time.now + 5
        sleep 0.1 until requested_tokens.size >= 2 || Time.now > deadline
      end

      assert_equal(["logs1", "logs2"], d.events.map {|_tag, _time, record| record["cloudwatch"] })
      assert_equal("T0", token_when_rejected)
      assert_equal(["T0", "token1"], requested_tokens.first(2))
      assert(d.logs.any? {|log| log.include?("buffer overflow") })
      assert(d.logs.none? {|log| log.include?("failed to emit an event") })
    end

    test "emit a fresh deep copy when a full output buffer rejects an event that a filter changes in place" do
      time_ms = (Time.now.to_f * 1000).floor
      cloudwatch_logs_events = [
        { timestamp: time_ms, message: { wrap: { payload: { id: 1, text: "x" * 20 }.to_json } }.to_json, ingestion_time: time_ms },
        { timestamp: time_ms, message: { wrap: { payload: { id: 2, text: "y" * 20 }.to_json } }.to_json, ingestion_time: time_ms },
      ]
      @client.stub_responses(:get_log_events, ->(context) {
        case context.params[:next_token]
        when "T0"
          { events: cloudwatch_logs_events, next_forward_token: "token1" }
        else
          { events: [], next_forward_token: context.params[:next_token] || "token0" }
        end
      })

      d = create_driver(default_config)
      storage = d.instance.instance_variable_get(:@next_token_storage)
      storage.put(d.instance.state_key_for(log_stream_name), "T0")
      router = d.instance.router
      original_emit = router.method(:emit)
      rejected = false
      stub(router).emit do |tag, time, record|
        # Mimic filter_parser with key_name $.wrap.payload / remove_key_name_field true /
        # reserve_data true: parse the nested JSON and delete the field.
        payload = record["wrap"].delete("payload")
        raise "payload does not exist" unless payload
        record.merge!(JSON.parse(payload))
        if record["id"] == 1 && !rejected
          rejected = true
          raise Fluent::Plugin::Buffer::BufferOverflowError, "buffer space has too many data"
        end
        original_emit.call(tag, time, record)
      end
      d.run(timeout: 10) do
        deadline = Time.now + 5
        sleep 0.1 until d.events.size >= 2 || Time.now > deadline
      end

      assert_equal([1, 2], d.events.map {|_tag, _time, record| record["id"] })
      assert(d.logs.any? {|log| log.include?("buffer overflow") })
      assert(d.logs.none? {|log| log.include?("failed to emit an event") })
      assert(d.logs.none? {|log| log.include?("payload does not exist") })
    end

    test "keep the storage key when a filter changes metadata log_stream_name in place" do
      time_ms = (Time.now.to_f * 1000).floor
      stream = "streamA"
      cloudwatch_logs_events = [
        { timestamp: time_ms, message: { cloudwatch: "logs1" }.to_json, ingestion_time: time_ms },
      ]
      log_stream = Aws::CloudWatchLogs::Types::LogStream.new(log_stream_name: stream)
      @client.stub_responses(:describe_log_streams, { log_streams: [log_stream], next_token: nil })
      @client.stub_responses(:get_log_events, ->(context) {
        case context.params[:next_token]
        when "T0"
          { events: cloudwatch_logs_events, next_forward_token: "token1" }
        else
          { events: [], next_forward_token: context.params[:next_token] || "token0" }
        end
      })

      d = create_driver(<<-EOC)
        tag test
        @type cloudwatch_logs
        log_group_name #{log_group_name}
        log_stream_name stream
        use_log_stream_name_prefix true
        include_metadata true
        fetch_interval 1
        #{aws_key_id}
        #{aws_sec_key}
        #{region}
        #{endpoint}
      EOC
      storage = d.instance.instance_variable_get(:@next_token_storage)
      token_key = d.instance.state_key_for(stream)
      storage.put(token_key, "T0")
      router = d.instance.router
      original_emit = router.method(:emit)
      stub(router).emit do |tag, time, record|
        record["metadata"]["log_stream_name"].upcase!
        original_emit.call(tag, time, record)
      end
      d.run(timeout: 10) do
        deadline = Time.now + 5
        sleep 0.1 until storage.get(token_key) == "token1" || Time.now > deadline
      end

      assert_equal(["logs1"], d.events.map {|_tag, _time, record| record["cloudwatch"] })
      assert_equal("STREAMA", d.events[0][2]["metadata"]["log_stream_name"])
      assert_equal("token1", storage.get(token_key))
      assert_nil(storage.get(d.instance.state_key_for("STREAMA")))
    end

    test "read the events again after a restart when the plugin stops while an output buffer is full" do
      time_ms = (Time.now.to_f * 1000).floor
      cloudwatch_logs_events = [
        { timestamp: time_ms, message: { cloudwatch: "logs1" }.to_json, ingestion_time: time_ms },
      ]
      requested_tokens = []
      @client.stub_responses(:get_log_events, ->(context) {
        requested_tokens << context.params[:next_token]
        case context.params[:next_token]
        when "T0"
          { events: cloudwatch_logs_events, next_forward_token: "token1" }
        when "token1"
          { events: [], next_forward_token: "token1" }
        else
          { events: [], next_forward_token: "token0" }
        end
      })

      Dir.mktmpdir do |dir|
        path = "#{dir}/next_tokens.json"
        config = default_config + <<-EOC
          <storage>
            @type local
            persistent true
            path #{path}
          </storage>
        EOC

        d = create_driver(config)
        token_key = d.instance.state_key_for(log_stream_name)
        storage = d.instance.instance_variable_get(:@next_token_storage)
        storage.put(token_key, "T0")
        rejections = Queue.new
        stub(d.instance.router).emit do |_tag, _time, _record|
          rejections.push(:rejected)
          raise Fluent::Plugin::Buffer::BufferOverflowError, "buffer space has too many data"
        end
        d.run(timeout: 10) do
          rejections.pop
          # Fluentd stops every plugin before it shuts any of them down.
          d.instance.stop
          # If the runner retries after stop, let it go back to its wait.
          begin
            rejections.pop(timeout: 2)
          rescue ThreadError
            # Timed out: the runner did not retry after stop.
          end
          sleep 0.2
        end
        assert_equal([], d.events)
        assert_equal(["T0"], requested_tokens)
        assert_equal("T0", JSON.parse(File.read(path))[token_key])

        stub(Aws::CloudWatchLogs::Client).new(anything) { @client }
        d = create_driver(config)
        d.run(expect_emits: 1, timeout: 5)
        assert_equal(["logs1"], d.events.map {|_tag, _time, record| record["cloudwatch"] })
        assert_equal(["T0", "T0"], requested_tokens.first(2))
      end
    end

    test "store the next token before emit when the request has no token, so a restart continues after that page" do
      time_ms = (Time.now.to_f * 1000).floor
      first_page = (1..4).map {|i|
        { timestamp: time_ms, message: { id: i }.to_json, ingestion_time: time_ms }
      }
      after_token1 = (5..9).map {|i|
        { timestamp: time_ms, message: { id: i }.to_json, ingestion_time: time_ms }
      }
      newest_after_gap = (8..9).map {|i|
        { timestamp: time_ms, message: { id: i }.to_json, ingestion_time: time_ms }
      }
      requested_tokens = []
      @client.stub_responses(:get_log_events, ->(context) {
        requested_tokens << context.params[:next_token]
        case context.params[:next_token]
        when nil
          if requested_tokens.count(nil) == 1
            { events: first_page, next_forward_token: "token1" }
          else
            { events: newest_after_gap, next_forward_token: "token_newest" }
          end
        when "token1"
          { events: after_token1, next_forward_token: "token2" }
        else
          { events: [], next_forward_token: context.params[:next_token] }
        end
      })

      Dir.mktmpdir do |dir|
        path = "#{dir}/next_tokens.json"
        config = default_config + <<-EOC
          <storage>
            @type local
            persistent true
            path #{path}
          </storage>
        EOC

        d = create_driver(config)
        token_key = d.instance.state_key_for(log_stream_name)
        rejections = Queue.new
        stub(d.instance.router).emit do |_tag, _time, _record|
          rejections.push(:rejected)
          raise Fluent::Plugin::Buffer::BufferOverflowError, "buffer space has too many data"
        end
        d.run(timeout: 10) do
          rejections.pop
          d.instance.stop
          begin
            rejections.pop(timeout: 2)
          rescue ThreadError
          end
          sleep 0.2
        end
        assert_equal("token1", JSON.parse(File.read(path))[token_key])

        stub(Aws::CloudWatchLogs::Client).new(anything) { @client }
        d = create_driver(config)
        d.run(timeout: 10) do
          deadline = Time.now + 5
          sleep 0.1 until d.events.size >= 5 || Time.now > deadline
        end
        assert_equal((5..9).to_a, d.events.map {|_tag, _time, record| record["id"] })
        assert_equal([nil, "token1"], requested_tokens.first(2))
      end
    end

    data("plain", "")
    data("add_log_group_name", "add_log_group_name true")
    data("include_metadata", "include_metadata true")
    test "skip a message that the parser cannot parse" do |option|
      time_ms = (Time.now.to_f * 1000).floor
      cloudwatch_logs_events = [
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: "not matching"),
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: "level=info msg=ok"),
      ]
      @client.stub_responses(:get_log_events, { events: cloudwatch_logs_events, next_forward_token: nil })

      d = create_driver(<<-EOC)
        tag test
        @type cloudwatch_logs
        log_group_name group
        log_stream_name stream
        fetch_interval 1
        region us-east-1
        #{option}
        <parse>
          @type regexp
          expression /^level=(?<level>\\w+) msg=(?<msg>.*)$/
        </parse>
      EOC
      d.run(expect_emits: 1, timeout: 5)

      assert_equal([["test", {"level" => "info", "msg" => "ok"}]], d.events.first(1).map {|tag, _time, record| [tag, record.slice("level", "msg")] })
      assert_equal([], d.error_events)
    end

    test "emit with aws_timestamp" do
      time_ms = (Time.now.to_f * 1000).floor
      log_time_ms = time_ms - 10000
      log_time_str = Time.at(log_time_ms / 1000.floor).to_s
      log_stream = Aws::CloudWatchLogs::Types::LogStream.new(log_stream_name: "stream_name")
      @client.stub_responses(:describe_log_streams, { log_streams: [log_stream], next_token: nil })
      cloudwatch_logs_events = [
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: "#{log_time_str},Cloudwatch non json logs1"),
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: "#{log_time_str},Cloudwatch non json logs2")
      ]
      @client.stub_responses(:get_log_events, { events: cloudwatch_logs_events, next_forward_token: nil })

      d = create_driver(csv_format_config_aws_timestamp)
      d.run(expect_emits: 2, timeout: 5)

      events = d.events
      assert_equal(2, events.size)
      assert_equal(["test", (time_ms / 1000).floor, { "message" => "Cloudwatch non json logs1" }], events[0])
      assert_equal(["test", (time_ms / 1000).floor, { "message" => "Cloudwatch non json logs2" }], events[1])
    end

    test "emit with log_timestamp" do
      time_ms = (Time.now.to_f * 1000).floor
      log_time_ms = time_ms - 10000
      log_time_str = Time.at(log_time_ms / 1000.floor).to_s
      log_stream = Aws::CloudWatchLogs::Types::LogStream.new(log_stream_name: "stream_name")
      @client.stub_responses(:describe_log_streams, { log_streams: [log_stream], next_token: nil })
      cloudwatch_logs_events = [
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: "#{log_time_str},Cloudwatch non json logs1"),
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: "#{log_time_str},Cloudwatch non json logs2")
      ]
      @client.stub_responses(:get_log_events, { events: cloudwatch_logs_events, next_forward_token: nil })

      d = create_driver(csv_format_config)
      d.run(expect_emits: 2, timeout: 5)

      emits = d.events
      assert_equal(2, emits.size)
      assert_equal(["test", (log_time_ms / 1000).floor, { "message" => "Cloudwatch non json logs1" }], emits[0])
      assert_equal(["test", (log_time_ms / 1000).floor, { "message" => "Cloudwatch non json logs2" }], emits[1])
    end

    test "emit with format" do
      config = <<-CONFIG
        tag test
        @type cloudwatch_logs
        log_group_name #{log_group_name}
        log_stream_name #{log_stream_name}
        state_file /tmp/state
        format /^(?<cloudwatch>[^ ]*)?/
        #{aws_key_id}
        #{aws_sec_key}
        #{region}
        #{endpoint}
      CONFIG
      time_ms = (Time.now.to_f * 1000).floor

      log_stream = Aws::CloudWatchLogs::Types::LogStream.new(log_stream_name: "stream_name")
      @client.stub_responses(:describe_log_streams, { log_streams: [log_stream], next_token: nil })
      cloudwatch_logs_events = [
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: "logs1", ingestion_time: time_ms),
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms, message: "logs2", ingestion_time: time_ms)
      ]
      @client.stub_responses(:get_log_events, { events: cloudwatch_logs_events, next_forward_token: nil })

      d = create_driver(config)
      d.run(expect_emits: 2, timeout: 5)

      events = d.events
      assert_equal(2, events.size)
      assert_equal("test", events[0][0])
      assert_in_delta(time_ms / 1000.0, events[0][1], 1.0)
      assert_equal({ "cloudwatch" => "logs1" }, events[0][2])
      assert_equal("test", events[1][0])
      assert_in_delta(time_ms / 1000.0, events[1][1], 1.0)
      assert_equal({ "cloudwatch" => "logs2" }, events[1][2])
    end

    test "emit with prefix" do
      config = <<-CONFIG
        tag test
        @type cloudwatch_logs
        log_group_name #{log_group_name}
        log_stream_name testprefix
        use_log_stream_name_prefix true
        state_file /tmp/state
        #{aws_key_id}
        #{aws_sec_key}
        #{region}
        #{endpoint}
      CONFIG
      time_ms = (Time.now.to_f * 1000).floor
      log_stream1 = Aws::CloudWatchLogs::Types::LogStream.new(log_stream_name: "stream_name")
      log_stream2 = Aws::CloudWatchLogs::Types::LogStream.new(log_stream_name: "stream_name")
      @client.stub_responses(:describe_log_streams, { log_streams: [log_stream1, log_stream2], next_token: nil })
      cloudwatch_logs_events1 = [
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms + 1000, message: { cloudwatch: "logs1" }.to_json, ingestion_time: time_ms),
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms + 2000, message: { cloudwatch: "logs2" }.to_json, ingestion_time: time_ms)
      ]
      cloudwatch_logs_events2 = [
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms + 3000, message: { cloudwatch: "logs3" }.to_json, ingestion_time: time_ms),
        Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms + 4000, message: { cloudwatch: "logs4" }.to_json, ingestion_time: time_ms)
      ]
      @client.stub_responses(:get_log_events, [
        { events: cloudwatch_logs_events1, next_forward_token: nil },
        { events: cloudwatch_logs_events2, next_forward_token: nil },
      ])

      d = create_driver(config)
      d.run(expect_emits: 4, timeout: 5)

      events = d.events
      assert_equal(4, events.size)
      assert_equal(["test", (time_ms + 1000) / 1000, { "cloudwatch" => "logs1" }], events[0])
      assert_equal(["test", (time_ms + 2000) / 1000, { "cloudwatch" => "logs2" }], events[1])
      assert_equal(["test", (time_ms + 3000) / 1000, { "cloudwatch" => "logs3" }], events[2])
      assert_equal(["test", (time_ms + 4000) / 1000, { "cloudwatch" => "logs4" }], events[3])
    end

    test "emit with today's log stream" do
      omit "This testcase is unstable in CI." if ENV["CI"] == "true"

      config = <<-CONFIG
        tag test
        @type cloudwatch_logs
        log_group_name #{log_group_name}
        use_todays_log_stream true
        state_file /tmp/state
        fetch_interval 0.1
        #{aws_key_id}
        #{aws_sec_key}
        #{region}
        #{endpoint}
      CONFIG

      today = Date.today.strftime("%Y/%m/%d")
      yesterday = (Date.today - 1).strftime("%Y/%m/%d")
      time_ms = (Time.now.to_f * 1000).floor

      log_stream = ->(name) { Aws::CloudWatchLogs::Types::LogStream.new(log_stream_name: "#{name}_#{SecureRandom.uuid}") }
      @client.stub_responses(:describe_log_streams, ->(context) {
        if context.params[:log_stream_name_prefix].start_with?(today)
          { log_streams: [log_stream.call(today)], next_token: nil }
        elsif context.params[:log_stream_name_prefix].start_with?(yesterday)
          { log_streams: [log_stream.call(yesterday)], next_token: nil }
        else
          { log_streams: [], next_token: nil }
        end
      })
      count = 0
      @client.stub_responses(:get_log_events, ->(context) {
        n = count * 2 + 1
        cloudwatch_logs_events = [
          Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms + n * 1000, message: { cloudwatch: "logs#{n}" }.to_json, ingestion_time: time_ms),
          Aws::CloudWatchLogs::Types::OutputLogEvent.new(timestamp: time_ms + (n + 1) * 1000, message: { cloudwatch: "logs#{n + 1}" }.to_json, ingestion_time: time_ms)
        ]
        count += 1
        if context.params[:log_stream_name].start_with?(today)
          { events: cloudwatch_logs_events, next_forward_token: nil }
        elsif context.params[:log_stream_name].start_with?(yesterday)
          { events: cloudwatch_logs_events, next_forward_token: nil }
        else
          flunk("Failed log_stream_name: #{context.params[:log_stream_name]}")
        end
      })

      d = create_driver(config)
      d.run(expect_emits: 8, timeout: 15)

      events = d.events
      assert_equal(8, events.size)
      assert_equal(["test", ((time_ms + 1000) / 1000), { "cloudwatch" => "logs1" }], events[0])
      assert_equal(["test", ((time_ms + 2000) / 1000), { "cloudwatch" => "logs2" }], events[1])
      assert_equal(["test", ((time_ms + 3000) / 1000), { "cloudwatch" => "logs3" }], events[2])
      assert_equal(["test", ((time_ms + 4000) / 1000), { "cloudwatch" => "logs4" }], events[3])
      assert_equal(["test", ((time_ms + 5000) / 1000), { "cloudwatch" => "logs5" }], events[4])
      assert_equal(["test", ((time_ms + 6000) / 1000), { "cloudwatch" => "logs6" }], events[5])
      assert_equal(["test", ((time_ms + 7000) / 1000), { "cloudwatch" => "logs7" }], events[6])
      assert_equal(["test", ((time_ms + 8000) / 1000), { "cloudwatch" => "logs8" }], events[7])
    end

    test "retry on Aws::CloudWatchLogs::Errors::ThrottlingException in get_log_events" do
      config = <<-CONFIG
        tag test
        @type cloudwatch_logs
        log_group_name #{log_group_name}
        state_file /tmp/state
        fetch_interval 0.1
        throttling_retry_seconds 0.2
      CONFIG

      # it will raises the error 2 times
      counter = 0
      times = 2
      stub(@client).get_log_events(anything) {
        counter += 1
        counter <= times ? raise(Aws::CloudWatchLogs::Errors::ThrottlingException.new(nil, "error")) : OpenStruct.new(events: [], next_forward_token: nil)
      }

      d = create_driver(config)

      # so, it is expected to valid_next_token once
      mock(d.instance).valid_next_token(nil, nil).once

      d.run
      assert_equal(2, d.logs.select {|l| l =~ /ThrottlingException get_log_events. Waiting 0.2 seconds to retry/ }.size)
    end

    test "retry on Aws::CloudWatchLogs::Errors::ThrottlingException in describe_log_streams" do
      config = <<-CONFIG
        tag test
        @type cloudwatch_logs
        log_group_name #{log_group_name}
        use_log_stream_name_prefix true
        state_file /tmp/state
        fetch_interval 0.1
        throttling_retry_seconds 0.2
      CONFIG

      # it will raises the error 2 times
      log_stream = Aws::CloudWatchLogs::Types::LogStream.new(log_stream_name: "stream_name")
      counter = 0
      times = 2
      stub(@client).describe_log_streams(anything) {
        counter += 1
        counter <= times ? raise(Aws::CloudWatchLogs::Errors::ThrottlingException.new(nil, "error")) : OpenStruct.new(log_streams: [log_stream], next_token: nil)
      }

      d = create_driver(config)

      d.run
      assert_equal(2, d.logs.select {|l| l =~ /ThrottlingException describe_log_streams. Waiting 0.2 seconds to retry/ }.size)
    end
  end

  private

  def default_config
    <<-EOC
      tag test
      @type cloudwatch_logs
      log_group_name #{log_group_name}
      log_stream_name #{log_stream_name}
      state_file /tmp/state
      fetch_interval 1
      #{aws_key_id}
      #{aws_sec_key}
      #{region}
      #{endpoint}
    EOC
  end

  def csv_format_config
    <<-EOC
    tag test
    @type cloudwatch_logs
    log_group_name #{log_group_name}
    log_stream_name #{log_stream_name}
    state_file /tmp/state
    fetch_interval 1
    #{aws_key_id}
    #{aws_sec_key}
    #{region}
    #{endpoint}
    format csv
    keys time,message
    time_key time
  EOC
  end

  def csv_format_config_aws_timestamp
    csv_format_config.concat("use_aws_timestamp true")
  end

  def create_driver(conf = default_config)
    Fluent::Test::Driver::Input.new(Fluent::Plugin::CloudwatchLogsInput).configure(conf)
  end
end
