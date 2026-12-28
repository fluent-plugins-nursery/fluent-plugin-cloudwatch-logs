# coding: utf-8
require_relative '../test_helper'
require 'fileutils'
require 'fluent/test/driver/output'
require 'fluent/test/helpers'
require 'fluent/plugin/out_cloudwatch_logs'

class CloudwatchLogsOutputTest < Test::Unit::TestCase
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
        log_group_name test_group
        log_stream_name test_stream
        auto_create_stream false
        log_group_aws_tags { "tagkey": "tagvalue", "tagkey_2": "tagvalue_2"}
        retention_in_days 5
        message_keys fluentd, aws, cloudwatch
      EOC

      assert_equal('test_id', d.instance.aws_key_id)
      assert_equal('test_key', d.instance.aws_sec_key)
      assert_equal('us-east-1', d.instance.region)
      assert_equal('test_group', d.instance.log_group_name)
      assert_equal('test_stream', d.instance.log_stream_name)
      assert_equal(false, d.instance.auto_create_stream)
      assert_equal("tagvalue", d.instance.log_group_aws_tags.fetch("tagkey"))
      assert_equal("tagvalue_2", d.instance.log_group_aws_tags.fetch("tagkey_2"))
      assert_equal(5, d.instance.retention_in_days)
      assert_equal(:json, d.instance.json_handler)
      assert_equal(["fluentd","aws","cloudwatch"], d.instance.message_keys)
    end

    data("log_group_aws_tags and log_group_aws_tags_key",
         ["log_group_aws_tags {\"tag1\": \"value1\"}\nlog_group_aws_tags_key aws_tags",
          "Set only one of log_group_aws_tags, log_group_aws_tags_key"])
    data("retention_in_days and retention_in_days_key",
         ["retention_in_days 7\nretention_in_days_key retention",
          "Set only one of retention_in_days, retention_in_days_key"])
    def test_configure_exclusive_parameters(data)
      params, message = data
      assert_raise(Fluent::ConfigError.new(message)) do
        create_driver(<<-EOC)
          @type cloudwatch_logs
          region us-east-1
          log_group_name test_group
          log_stream_name test_stream
          #{params}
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

    def test_write
      new_log_stream

      d = create_driver
      time = event_time
      d.run(default_tag: fluentd_tag, flush: true) do
        d.feed(time, {'cloudwatch' => 'logs1'})
        # Addition converts EventTime to seconds
        d.feed(time + 1, {'cloudwatch' => 'logs2'})
      end

      sleep 10

      logs = d.logs
      events = get_log_events
      assert_equal(2, events.size)
      assert_equal((time.to_f * 1000).floor, events[0].timestamp)
      assert_equal('{"cloudwatch":"logs1"}', events[0].message)
      assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
      assert_equal('{"cloudwatch":"logs2"}', events[1].message)

      assert(logs.any?{|log| log.include?("Called PutLogEvents API") })
    end

    sub_test_case "formatter" do
      test "csv" do
        new_log_stream

        config = {'@type' => 'cloudwatch_logs',
                  'auto_create_stream' => true,
                  'log_stream_name' => log_stream_name,
                  'log_group_name' => log_group_name,
                  '@log_level' => 'debug'}
        config.merge!(config_elementify(aws_key_id)) if aws_key_id
        config.merge!(config_elementify(aws_sec_key)) if aws_sec_key
        config.merge!(config_elementify(region)) if region
        config.merge!(config_elementify(endpoint)) if endpoint

        d = create_driver(
          Fluent::Config::Element.new('ROOT', '', config, [
                                        Fluent::Config::Element.new('buffer', 'tag, time', {
                                                                      '@type' => 'memory',
                                                                      'timekey' => 3600
                                                                    }, []),
                                        Fluent::Config::Element.new('format', '', {
                                                                      '@type' => 'csv',
                                                                      'fields' => ["message","cloudwatch"],
                                                                    }, []),
                                      ]))

        time = event_time
        d.run(default_tag: fluentd_tag, flush: true) do
          d.feed(time, {'cloudwatch' => 'logs1'})
          # Addition converts EventTime to seconds
          d.feed(time + 1, {'cloudwatch' => 'logs2'})
        end

        sleep 10

        logs = d.logs
        events = get_log_events
        assert_equal(2, events.size)
        assert_equal((time.to_f * 1000).floor, events[0].timestamp)
        assert_equal('"","logs1"', events[0].message.strip)
        assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
        assert_equal('"","logs2"', events[1].message.strip)

        assert(logs.any?{|log| log.include?("Called PutLogEvents API") })
      end

      test "ltsv" do
        new_log_stream

        config = {'@type' => 'cloudwatch_logs',
                  'auto_create_stream' => true,
                  'log_stream_name' => log_stream_name,
                  'log_group_name' => log_group_name,
                  '@log_level' => 'debug'}
        config.merge!(config_elementify(aws_key_id)) if aws_key_id
        config.merge!(config_elementify(aws_sec_key)) if aws_sec_key
        config.merge!(config_elementify(region)) if region
        config.merge!(config_elementify(endpoint)) if endpoint

        d = create_driver(
          Fluent::Config::Element.new('ROOT', '', config, [
                                        Fluent::Config::Element.new('buffer', 'tag, time', {
                                                                      '@type' => 'memory',
                                                                      'timekey' => 3600
                                                                    }, []),
                                        Fluent::Config::Element.new('format', '', {
                                                                      '@type' => 'ltsv',
                                                                      'fields' => ["message","cloudwatch"],
                                                                    }, []),
                                      ]))

        time = event_time
        d.run(default_tag: fluentd_tag, flush: true) do
          d.feed(time, {'cloudwatch' => 'logs1'})
          # Addition converts EventTime to seconds
          d.feed(time + 1, {'cloudwatch' => 'logs2'})
        end

        sleep 10

        logs = d.logs
        events = get_log_events
        assert_equal(2, events.size)
        assert_equal((time.to_f * 1000).floor, events[0].timestamp)
        assert_equal('cloudwatch:logs1', events[0].message.strip)
        assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
        assert_equal('cloudwatch:logs2', events[1].message.strip)

        assert(logs.any?{|log| log.include?("Called PutLogEvents API") })
      end

      test "single_value" do
        new_log_stream

        config = {'@type' => 'cloudwatch_logs',
                  'auto_create_stream' => true,
                  'log_stream_name' => log_stream_name,
                  'log_group_name' => log_group_name,
                  '@log_level' => 'debug'}
        config.merge!(config_elementify(aws_key_id)) if aws_key_id
        config.merge!(config_elementify(aws_sec_key)) if aws_sec_key
        config.merge!(config_elementify(region)) if region
        config.merge!(config_elementify(endpoint)) if endpoint

        d = create_driver(
          Fluent::Config::Element.new('ROOT', '', config, [
                                        Fluent::Config::Element.new('buffer', 'tag, time', {
                                                                      '@type' => 'memory',
                                                                      'timekey' => 3600
                                                                    }, []),
                                        Fluent::Config::Element.new('format', '', {
                                                                      '@type' => 'single_value',
                                                                      'message_key' => "cloudwatch",
                                                                    }, []),
                                      ]))

        time = event_time
        d.run(default_tag: fluentd_tag, flush: true) do
          d.feed(time, {'cloudwatch' => 'logs1', 'message' => 'Hi!'})
          # Addition converts EventTime to seconds
          d.feed(time + 1, {'cloudwatch' => 'logs2', 'message' => 'Hi!'})
        end

        sleep 10

        logs = d.logs
        events = get_log_events
        assert_equal(2, events.size)
        assert_equal((time.to_f * 1000).floor, events[0].timestamp)
        assert_equal('logs1', events[0].message.strip)
        assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
        assert_equal('logs2', events[1].message.strip)

        assert(logs.any?{|log| log.include?("Called PutLogEvents API") })
      end
    end

    def test_write_utf8
      new_log_stream

      d = create_driver
      time = event_time
      d.run(default_tag: fluentd_tag) do
        d.feed(time, { 'cloudwatch' => 'これは日本語です'.force_encoding('UTF-8')})
      end

      sleep 10

      events = get_log_events
      assert_equal(1, events.size)
      assert_equal((time.to_f * 1000).floor, events[0].timestamp)
      assert_equal('{"cloudwatch":"これは日本語です"}', events[0].message)
    end

    def test_write_24h_apart
      new_log_stream

      d = create_driver(<<-EOC)
        #{default_config}
        log_group_name #{log_group_name}
        log_stream_name #{log_stream_name}
        utc
      EOC
      time = event_time
      d.run(default_tag: fluentd_tag) do
        d.feed(time - 60 * 60 * 25, {'cloudwatch' => 'logs0'})
        d.feed(time, {'cloudwatch' => 'logs1'})
        d.feed(time + 1, {'cloudwatch' => 'logs2'})
      end

      sleep 10

      events = get_log_events
      assert_equal(3, events.size)
      assert_equal((time.to_i - 60 * 60 * 25) * 1000, events[0].timestamp)
      assert_equal('{"cloudwatch":"logs0"}', events[0].message)
      assert_equal((time.to_f * 1000).floor, events[1].timestamp)
      assert_equal('{"cloudwatch":"logs1"}', events[1].message)
      assert_equal((time.to_i + 1) * 1000, events[2].timestamp)
      assert_equal('{"cloudwatch":"logs2"}', events[2].message)
    end

    def test_write_with_message_keys
      new_log_stream

      d = create_driver(<<-EOC)
        #{default_config}
        message_keys message,cloudwatch
        log_group_name #{log_group_name}
        log_stream_name #{log_stream_name}
      EOC

      time = event_time
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'cloudwatch' => 'logs1', 'message' => 'message1'})
        d.feed(time + 1, {'cloudwatch' => 'logs2', 'message' => 'message2'})
      end

      sleep 10

      events = get_log_events
      assert_equal(2, events.size)
      assert_equal((time.to_f * 1000).floor, events[0].timestamp)
      assert_equal('message1 logs1', events[0].message)
      assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
      assert_equal('message2 logs2', events[1].message)
    end

    def test_write_with_max_message_length
      new_log_stream

      d = create_driver(<<-EOC)
        #{default_config}
        message_keys message,cloudwatch
        max_message_length 10
        log_group_name #{log_group_name}
        log_stream_name #{log_stream_name}
      EOC

      time = event_time
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'cloudwatch' => 'logs1', 'message' => 'message1'})
        d.feed(time + 1, {'cloudwatch' => 'logs2', 'message' => 'message2'})
      end

      sleep 10

      events = get_log_events
      assert_equal(2, events.size)
      assert_equal((time.to_f * 1000).floor, events[0].timestamp)
      assert_equal('message1 l', events[0].message)
      assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
      assert_equal('message2 l', events[1].message)
    end

    def test_write_use_tag_as_group
      new_log_stream

      d = create_driver(<<-EOC)
        #{default_config}
        message_keys message,cloudwatch
        use_tag_as_group true
        log_stream_name #{log_stream_name}
      EOC

      time = event_time
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'cloudwatch' => 'logs1', 'message' => 'message1'})
        d.feed(time + 1, {'cloudwatch' => 'logs2', 'message' => 'message2'})
      end

      sleep 10

      events = get_log_events(fluentd_tag)
      assert_equal(2, events.size)
      assert_equal((time.to_f * 1000).floor, events[0].timestamp)
      assert_equal('message1 logs1', events[0].message)
      assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
      assert_equal('message2 logs2', events[1].message)
    end

    def test_write_use_tag_as_stream
      new_log_stream

      d = create_driver(<<-EOC)
        #{default_config}
        message_keys message,cloudwatch
        use_tag_as_stream true
        log_group_name #{log_group_name}
      EOC

      time = event_time
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'cloudwatch' => 'logs1', 'message' => 'message1'})
        d.feed(time + 1, {'cloudwatch' => 'logs2', 'message' => 'message2'})
      end

      sleep 10

      events = get_log_events(log_group_name, fluentd_tag)
      assert_equal(2, events.size)
      assert_equal((time.to_f * 1000).floor, events[0].timestamp)
      assert_equal('message1 logs1', events[0].message)
      assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
      assert_equal('message2 logs2', events[1].message)
    end

    def test_write_use_placeholders
      new_log_stream

      config = {'@type' => 'cloudwatch_logs',
        'auto_create_stream' => true,
        'message_keys' => ["message","cloudwatch"],
        'log_stream_name' => "${tag}",
        'log_group_name' => log_group_name}
      config.merge!(config_elementify(aws_key_id)) if aws_key_id
      config.merge!(config_elementify(aws_sec_key)) if aws_sec_key
      config.merge!(config_elementify(region)) if region
      config.merge!(config_elementify(endpoint)) if endpoint

      d = create_driver(
        Fluent::Config::Element.new('ROOT', '', config,[
          Fluent::Config::Element.new('buffer', 'tag, time', {
            '@type' => 'memory',
            'timekey' => 3600
          }, [])
        ])
      )

      time = event_time
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'cloudwatch' => 'logs1', 'message' => 'message1'})
        d.feed(time + 1, {'cloudwatch' => 'logs2', 'message' => 'message2'})
      end

      sleep 10

      events = get_log_events(log_group_name, fluentd_tag)
      assert_equal(2, events.size)
      assert_equal((time.to_f * 1000).floor, events[0].timestamp)
      assert_equal('message1 logs1', events[0].message)
      assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
      assert_equal('message2 logs2', events[1].message)
    end

    def test_write_use_placeholders_parts
      new_log_stream

      config = {'@type' => 'cloudwatch_logs',
        'auto_create_stream' => true,
        'message_keys' => ["message","cloudwatch"],
        'log_stream_name' => "${tag[0]}-${tag[1]}-${tag[2]}-${tag[3]}",
        'log_group_name' => log_group_name}
      config.merge!(config_elementify(aws_key_id)) if aws_key_id
      config.merge!(config_elementify(aws_sec_key)) if aws_sec_key
      config.merge!(config_elementify(region)) if region
      config.merge!(config_elementify(endpoint)) if endpoint

      d = create_driver(
        Fluent::Config::Element.new('ROOT', '', config, [
          Fluent::Config::Element.new('buffer', 'tag, time', {
            '@type' => 'memory',
            'timekey' => 3600
          }, [])
        ])
      )

      time = event_time
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'cloudwatch' => 'logs1', 'message' => 'message1'})
        d.feed(time + 1, {'cloudwatch' => 'logs2', 'message' => 'message2'})
      end

      sleep 10

      events = get_log_events(log_group_name, 'fluent-plugin-cloudwatch-test')
      assert_equal(2, events.size)
      assert_equal((time.to_f * 1000).floor, events[0].timestamp)
      assert_equal('message1 logs1', events[0].message)
      assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
      assert_equal('message2 logs2', events[1].message)
    end

    def test_write_use_time_placeholders
      new_log_stream

      config = {'@type' => 'cloudwatch_logs',
        'auto_create_stream' => true,
        'message_keys' => ["message","cloudwatch"],
        'log_stream_name' => "fluent-plugin-cloudwatch-test-%Y%m%d",
        'log_group_name' => log_group_name}
      config.merge!(config_elementify(aws_key_id)) if aws_key_id
      config.merge!(config_elementify(aws_sec_key)) if aws_sec_key
      config.merge!(config_elementify(region)) if region
      config.merge!(config_elementify(endpoint)) if endpoint

      d = create_driver(
        Fluent::Config::Element.new('ROOT', '', config,[
          Fluent::Config::Element.new('buffer', 'tag, time', {
            '@type' => 'memory',
            'timekey' => 3600
          }, [])
        ])
      )

      time = event_time
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'cloudwatch' => 'logs1', 'message' => 'message1'})
        d.feed(time + 1, {'cloudwatch' => 'logs2', 'message' => 'message2'})
      end

      sleep 10

      events = get_log_events(log_group_name, "fluent-plugin-cloudwatch-test-#{Time.at(time).strftime("%Y%m%d")}")
      assert_equal(2, events.size)
      assert_equal((time.to_f * 1000).floor, events[0].timestamp)
      assert_equal('message1 logs1', events[0].message)
      assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
      assert_equal('message2 logs2', events[1].message)
    end

    def test_include_time_key
      new_log_stream

      d = create_driver(<<-EOC)
        #{default_config}
        include_time_key true
        log_group_name #{log_group_name}
        log_stream_name #{log_stream_name}
        utc
      EOC

      time = event_time
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'cloudwatch' => 'logs1'})
        d.feed(time + 1, {'cloudwatch' => 'logs2'})
      end

      sleep 10

      events = get_log_events
      assert_equal(2, events.size)
      assert_equal((time.to_f * 1000).floor, events[0].timestamp)
      assert_equal("{\"cloudwatch\":\"logs1\",\"time\":\"#{Time.at(time.to_r).utc.strftime("%Y-%m-%dT%H:%M:%SZ")}\"}", events[0].message)
      assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
      assert_equal("{\"cloudwatch\":\"logs2\",\"time\":\"#{Time.at((time+1).to_r).utc.strftime("%Y-%m-%dT%H:%M:%SZ")}\"}", events[1].message)
    end

    def test_include_time_key_localtime
      new_log_stream

      d = create_driver(<<-EOC)
        #{default_config}
        include_time_key true
        localtime true
        log_group_name #{log_group_name}
        log_stream_name #{log_stream_name}
      EOC

      time = event_time
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'cloudwatch' => 'logs1'})
        d.feed(time + 1, {'cloudwatch' => 'logs2'})
      end

      sleep 10

      events = get_log_events
      assert_equal(2, events.size)
      assert_equal((time.to_f * 1000).floor, events[0].timestamp)
      assert_equal("{\"cloudwatch\":\"logs1\",\"time\":\"#{Time.at(time.to_r).strftime("%Y-%m-%dT%H:%M:%S%:z")}\"}", events[0].message)
      assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
      assert_equal("{\"cloudwatch\":\"logs2\",\"time\":\"#{Time.at((time+1).to_r).to_time.strftime("%Y-%m-%dT%H:%M:%S%:z")}\"}", events[1].message)
    end

    def test_log_group_name_key_and_log_stream_name_key
      new_log_stream

      d = create_driver(<<-EOC)
        #{default_config}
        log_group_name_key group_name_key
        log_stream_name_key stream_name_key
        @log_level debug
      EOC

      stream1 = new_log_stream
      stream2 = new_log_stream

      records = [
        {'cloudwatch' => 'logs1', 'message' => 'message1', 'group_name_key' => log_group_name, 'stream_name_key' => stream1},
        {'cloudwatch' => 'logs2', 'message' => 'message1', 'group_name_key' => log_group_name, 'stream_name_key' => stream2},
        {'cloudwatch' => 'logs3', 'message' => 'message1', 'group_name_key' => log_group_name, 'stream_name_key' => stream1},
      ]

      time = event_time
      d.run(default_tag: fluentd_tag) do
        records.each_with_index do |record, i|
          d.feed(time + i, record)
        end
      end

      logs = d.logs
      # Call API once for each stream
      assert_equal(2, logs.select {|l| l =~ /Called PutLogEvents API/ }.size)

      sleep 10

      events = get_log_events(log_group_name, stream1)
      assert_equal(2, events.size)
      assert_equal(time.to_i * 1000, events[0].timestamp)
      assert_equal((time.to_i + 2) * 1000, events[1].timestamp)
      assert_equal(records[0], JSON.parse(events[0].message))
      assert_equal(records[2], JSON.parse(events[1].message))

      events = get_log_events(log_group_name, stream2)
      assert_equal(1, events.size)
      assert_equal((time.to_i + 1) * 1000, events[0].timestamp)
      assert_equal(records[1], JSON.parse(events[0].message))
    end

    def test_remove_log_group_name_key_and_remove_log_stream_name_key
      new_log_stream

      d = create_driver(<<-EOC)
        #{default_config}
        log_group_name_key group_name_key
        log_stream_name_key stream_name_key
        remove_log_group_name_key true
        remove_log_stream_name_key true
      EOC

      time = event_time
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'cloudwatch' => 'logs1', 'message' => 'message1', 'group_name_key' => log_group_name, 'stream_name_key' => log_stream_name})
      end

      sleep 10

      events = get_log_events(log_group_name, log_stream_name)
      assert_equal(1, events.size)
      assert_equal((time.to_f * 1000).floor, events[0].timestamp)
      assert_equal({'cloudwatch' => 'logs1', 'message' => 'message1'}, JSON.parse(events[0].message))
    end

    def test_log_group_aws_tags
      clear_log_group

      d = create_driver(<<-EOC)
        #{default_config}
        auto_create_stream true
        use_tag_as_stream true
        log_group_name_key group_name_key
        log_group_aws_tags {"tag1": "value1", "tag2": "value2"}
      EOC

      records = [
        {'cloudwatch' => 'logs1', 'message' => 'message1', 'group_name_key' => log_group_name},
        {'cloudwatch' => 'logs2', 'message' => 'message1', 'group_name_key' => log_group_name},
        {'cloudwatch' => 'logs3', 'message' => 'message1', 'group_name_key' => log_group_name},
      ]

      time = Time.now
      d.run(default_tag: fluentd_tag) do
        records.each_with_index do |record, i|
          d.feed(time.to_i + i, record)
        end
      end

      awstags = get_log_group_tags
      assert_equal("value1", awstags.fetch("tag1"))
      assert_equal("value2", awstags.fetch("tag2"))
    end

    def test_log_group_aws_tags_with_placeholders
      clear_log_group

      config = {
        "@type" => "cloudwatch_logs",
        "auto_create_stream" => true,
        "use_tag_as_stream" => true,
        "log_group_name_key" => "group_name_key",
        "log_group_aws_tags" => '{"tag1": "${tag}", "tag2": "${namespace_name}"}',
      }
      config.merge!(config_elementify(aws_key_id)) if aws_key_id
      config.merge!(config_elementify(aws_sec_key)) if aws_sec_key
      config.merge!(config_elementify(region)) if region
      config.merge!(config_elementify(endpoint)) if endpoint

      d = create_driver(
        Fluent::Config::Element.new('ROOT', '', config, [
          Fluent::Config::Element.new('buffer', 'tag, namespace_name', {
            '@type' => 'memory',
          }, [])
        ])
      )

      records = [
        {'cloudwatch' => 'logs1', 'message' => 'message1', 'group_name_key' => log_group_name, "namespace_name" => "fluentd"},
        {'cloudwatch' => 'logs2', 'message' => 'message1', 'group_name_key' => log_group_name, "namespace_name" => "fluentd"},
        {'cloudwatch' => 'logs3', 'message' => 'message1', 'group_name_key' => log_group_name, "namespace_name" => "fluentd"},
      ]

      time = Time.now
      d.run(default_tag: fluentd_tag) do
        records.each_with_index do |record, i|
          d.feed(time.to_i + i, record)
        end
      end

      awstags = get_log_group_tags
      assert_equal(fluentd_tag, awstags.fetch("tag1"))
      assert_equal("fluentd", awstags.fetch("tag2"))
    end

    def test_retention_in_days
      clear_log_group

      d = create_driver(<<-EOC)
        #{default_config}
        auto_create_stream true
        use_tag_as_stream true
        log_group_name_key group_name_key
        retention_in_days 7
      EOC

      records = [
        {'cloudwatch' => 'logs1', 'message' => 'message1', 'group_name_key' => log_group_name},
        {'cloudwatch' => 'logs2', 'message' => 'message1', 'group_name_key' => log_group_name},
        {'cloudwatch' => 'logs3', 'message' => 'message1', 'group_name_key' => log_group_name},
      ]

      time = Time.now
      d.run(default_tag: fluentd_tag) do
        records.each_with_index do |record, i|
          d.feed(time.to_i + i, record)
        end
      end

      retention = get_log_group_retention_days
      assert_equal(d.instance.retention_in_days, retention)
    end

    def test_invalid_retention_in_days
      clear_log_group

      d = create_driver(<<-EOC)
        #{default_config}
        auto_create_stream true
        use_tag_as_stream true
        log_group_name_key group_name_key
        retention_in_days 4
      EOC

      records = [
        {'cloudwatch' => 'logs1', 'message' => 'message1', 'group_name_key' => log_group_name},
        {'cloudwatch' => 'logs2', 'message' => 'message1', 'group_name_key' => log_group_name},
        {'cloudwatch' => 'logs3', 'message' => 'message1', 'group_name_key' => log_group_name},
      ]

      time = Time.now
      d.run(default_tag: fluentd_tag) do
        records.each_with_index do |record, i|
          d.feed(time.to_i + i, record)
        end
      end

      assert(d.logs.any?{|log| log.include?("failed to set retention policy for Log group")})
    end

    def test_remove_retention_in_days_key
      new_log_stream

      d = create_driver(<<-EOC)
        #{default_config}
        log_group_name #{log_group_name}
        log_stream_name #{log_stream_name}
        retention_in_days_key retention_in_days
        remove_retention_in_days_key true
      EOC

      records = [
        {'cloudwatch' => 'logs1', 'message' => 'message1', 'retention_in_days' => '7'},
        {'cloudwatch' => 'logs2', 'message' => 'message2', 'retention_in_days' => '7'},
      ]

      time = Time.now
      d.run(default_tag: fluentd_tag) do
        records.each_with_index do |record, i|
          d.feed(time.to_i + i, record)
        end
      end

      sleep 10

      events = get_log_events
      assert_equal(2, events.size)
      assert_equal({'cloudwatch' => 'logs1', 'message' => 'message1'}, JSON.parse(events[0].message))
      assert_equal({'cloudwatch' => 'logs2', 'message' => 'message2'}, JSON.parse(events[1].message))
    end

    def test_log_group_aws_tags_key
      clear_log_group

      d = create_driver(<<-EOC)
        #{default_config}
        auto_create_stream true
        use_tag_as_stream true
        log_group_name_key group_name_key
        log_group_aws_tags_key aws_tags
      EOC

      records = [
        {'cloudwatch' => 'logs1', 'message' => 'message1', 'group_name_key' => log_group_name, 'aws_tags' => {"tag1" => "value1", "tag2" => "value2"}},
        {'cloudwatch' => 'logs2', 'message' => 'message1', 'group_name_key' => log_group_name, 'aws_tags' => {"tag1" => "value1", "tag2" => "value2"}},
        {'cloudwatch' => 'logs3', 'message' => 'message1', 'group_name_key' => log_group_name, 'aws_tags' => {"tag1" => "value1", "tag2" => "value2"}}
      ]

      time = Time.now
      d.run(default_tag: fluentd_tag) do
        records.each_with_index do |record, i|
          d.feed(time.to_i + i, record)
        end
      end

      awstags = get_log_group_tags
      assert_equal("value1", awstags.fetch("tag1"))
      assert_equal("value2", awstags.fetch("tag2"))
    end

    def test_remove_log_group_aws_tags_key
      new_log_stream

      d = create_driver(<<-EOC)
        #{default_config}
        log_group_name #{log_group_name}
        log_stream_name #{log_stream_name}
        log_group_aws_tags_key log_group_tags
        remove_log_group_aws_tags_key true
      EOC

      records = [
        {'cloudwatch' => 'logs1', 'message' => 'message1', 'log_group_tags' => {"tag1" => "value1", "tag2" => "value2"}},
        {'cloudwatch' => 'logs2', 'message' => 'message2', 'log_group_tags' => {"tag1" => "value1", "tag2" => "value2"}},
      ]

      time = Time.now
      d.run(default_tag: fluentd_tag) do
        records.each_with_index do |record, i|
          d.feed(time.to_i + i, record)
        end
      end

      sleep 10

      events = get_log_events
      assert_equal(2, events.size)
      assert_equal({'cloudwatch' => 'logs1', 'message' => 'message1'}, JSON.parse(events[0].message))
      assert_equal({'cloudwatch' => 'logs2', 'message' => 'message2'}, JSON.parse(events[1].message))
    end

    def test_log_group_aws_tags_key_same_group_diff_tags
      clear_log_group

      d = create_driver(<<-EOC)
        #{default_config}
        auto_create_stream true
        use_tag_as_stream true
        log_group_name_key group_name_key
        log_group_aws_tags_key aws_tags
      EOC

      records = [
        {'cloudwatch' => 'logs1', 'message' => 'message1', 'group_name_key' => log_group_name, 'aws_tags' => {"tag1" => "value1", "tag2" => "value2"}},
        {'cloudwatch' => 'logs3', 'message' => 'message1', 'group_name_key' => log_group_name, 'aws_tags' => {"tag3" => "value3", "tag4" => "value4"}}
      ]

      time = Time.now
      d.run(default_tag: fluentd_tag) do
        records.each_with_index do |record, i|
          d.feed(time.to_i + i, record)
        end
      end

      awstags = get_log_group_tags
      assert_equal("value1", awstags.fetch("tag1"))
      assert_equal("value2", awstags.fetch("tag2"))
      assert_raise KeyError do
        awstags.fetch("tag3")
      end
      assert_raise KeyError do
        awstags.fetch("tag4")
      end
    end

    def test_log_group_aws_tags_key_no_tags
      clear_log_group

      d = create_driver(<<-EOC)
        #{default_config}
        auto_create_stream true
        log_group_name_key group_name_key
        log_stream_name_key stream_name_key
        remove_log_group_name_key true
        remove_log_stream_name_key true
        log_group_aws_tags_key aws_tags
      EOC

      stream = log_stream_name
      records = [
        {'cloudwatch' => 'logs1', 'message' => 'message1', 'group_name_key' => log_group_name, 'stream_name_key' => stream},
        {'cloudwatch' => 'logs2', 'message' => 'message2', 'group_name_key' => log_group_name, 'stream_name_key' => stream}
      ]

      time = Time.now
      d.run(default_tag: fluentd_tag) do
        records.each_with_index do |record, i|
          d.feed(time.to_i + i, record)
        end
      end

      sleep 10

      awstags = get_log_group_tags

      assert_raise KeyError do
        awstags.fetch("tag1")
      end

      events = get_log_events(log_group_name, stream)
      assert_equal(2, events.size)
      assert_equal(time.to_i * 1000, events[0].timestamp)
      assert_equal({'cloudwatch' => 'logs1', 'message' => 'message1'}, JSON.parse(events[0].message))
      assert_equal({'cloudwatch' => 'logs2', 'message' => 'message2'}, JSON.parse(events[1].message))
    end

    def test_retrying_on_throttling_exception_with_put_log_events_retry_limit_as_zero
      client = Aws::CloudWatchLogs::Client.new
      @called = false
      stub(client).put_log_events(anything) {
        raise(Aws::CloudWatchLogs::Errors::ThrottlingException.new(nil, "error"))
      }.once.ordered

      d = create_driver(<<-EOC)
        #{default_config}
        log_group_name #{log_group_name}
        log_stream_name #{log_stream_name}
        @log_level debug
        put_log_events_retry_limit 0
      EOC
      time = event_time
      d.instance.instance_variable_set(:@logs, client)
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'message' => 'message1'})
      end

      logs = d.logs
      assert_equal(0, logs.select {|l| l =~ /Called PutLogEvents API/ }.size)
      assert_equal(1, logs.select {|l| l =~ /failed to PutLogEvents/ }.size)
      assert_equal(0, logs.select {|l| l =~ /retry succeeded/ }.size)
    end

    def test_retrying_on_throttling_exception
      resp = Object.new
      mock(resp).rejected_log_events_info {}
      mock(resp).next_sequence_token {}
      client = Aws::CloudWatchLogs::Client.new
      @called = false
      stub(client).put_log_events(anything) {
        raise(Aws::CloudWatchLogs::Errors::ThrottlingException.new(nil, "error"))
      }.once.ordered
      stub(client).put_log_events(anything) { resp }.once.ordered

      d = create_driver
      time = event_time
      d.instance.instance_variable_set(:@logs, client)
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'message' => 'message1'})
      end

      logs = d.logs
      assert_equal(1, logs.select {|l| l =~ /Called PutLogEvents API/ }.size)
      assert_equal(1, logs.select {|l| l =~ /failed to PutLogEvents/ }.size)
      assert_equal(1, logs.select {|l| l =~ /retry succeeded/ }.size)
    end

    def test_retrying_on_throttling_exception_and_throw_away
      client = Aws::CloudWatchLogs::Client.new
      mock(client).put_log_events(anything).times(any_times) {
        raise(Aws::CloudWatchLogs::Errors::ThrottlingException.new(nil, "error"))
      }
      time = Fluent::Engine.now
      d = create_driver(<<-EOC)
        #{default_config}
        log_group_name #{log_group_name}
        log_stream_name #{log_stream_name}
        put_log_events_retry_limit 1
        @log_level debug
      EOC
      d.instance.instance_variable_set(:@logs, client)
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'message' => 'message1'})
      end

      logs = d.logs
      assert_equal(0, logs.select {|l| l =~ /Called PutLogEvents API/ }.size)
      assert_equal(3, logs.select {|l| l =~ /failed to PutLogEvents/ }.size)
      assert_equal(1, logs.select {|l| l =~ /failed to PutLogEvents and discard logs/ }.size)
    end

    def test_too_large_event
      time = Fluent::Engine.now
      d = create_driver(<<-EOC)
        #{default_config}
        log_group_name #{log_group_name}
        log_stream_name #{log_stream_name}
        @log_level debug
      EOC
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'message' => '*' * 1024 * 1024})
      end

      logs = d.logs
      assert(logs.any?{|log| log =~ /Log event in .* discarded because it is too large/})
    end

    def test_do_not_emit_empty_record
      new_log_stream

      d = create_driver(<<-EOC)
        #{default_config}
        message_keys cloudwatch,message
        log_group_name #{log_group_name}
        log_stream_name #{log_stream_name}
      EOC

      time = event_time
      d.run(default_tag: fluentd_tag) do
        d.feed(time, {'cloudwatch' => 'logs1', 'message' => ''})
        d.feed(time + 1, {'cloudwatch' => '', 'message' => 'message2'})
        d.feed(time + 2, {'cloudwatch' => '', 'message' => ''})
      end

      sleep 10

      events = get_log_events
      assert_equal(2, events.size)
      assert_equal((time.to_f * 1000).floor, events[0].timestamp)
      assert_equal('logs1', events[0].message)
      assert_equal((time.to_i + 1) * 1000, events[1].timestamp)
      assert_equal('message2', events[1].message)

      logs = d.logs
      assert(logs.any?{|log| log =~ /Within specified message_key\(s\): \(cloudwatch,message\) do not have non-empty record. Skip./})
    end
  end

  def test_scrub_record
    record = {
      "hash" => {
        "str" => "\xAE",
      },
      "array" => [
        "\xAE",
      ],
      "str" => "\xAE",
    }

    d = create_driver
    d.instance.send(:scrub_record!, record)

    assert_equal("�", record["hash"]["str"])
    assert_equal("�", record["array"][0])
    assert_equal("�", record["str"])
  end

  sub_test_case "empty names from the record" do
    def stubbed_client
      Aws::CloudWatchLogs::Client.new(
        stub_responses: true,
        region: "us-east-1",
        credentials: Aws::Credentials.new("test_id", "test_key"),
      )
    end

    data("empty stream", [{"stream" => "", "group" => "test_group", "message" => "message1"}, /stream_name is empty \(group_name=test_group\)/])
    data("empty group", [{"stream" => "test_stream", "group" => "", "message" => "message1"}, /group_name is nil or empty \(stream_name=test_stream\)/])
    data("missing group", [{"stream" => "test_stream", "message" => "message1"}, /group_name is nil or empty \(stream_name=test_stream\)/])
    data("float group", [{"stream" => "test_stream", "group" => 1.5, "message" => "message1"}, /group_name and stream_name must be strings \(group_name=1.5, stream_name="test_stream"\)/])
    data("boolean stream", [{"stream" => true, "group" => "test_group", "message" => "message1"}, /group_name and stream_name must be strings \(group_name="test_group", stream_name=true\)/])
    data("hash group", [{"stream" => "test_stream", "group" => {"name" => "x"}, "message" => "message1"}, /group_name and stream_name must be strings/])
    def test_skip_records_without_usable_names(data)
      record, warning = data
      client = stubbed_client
      d = create_driver(<<-EOC)
        @type cloudwatch_logs
        region us-east-1
        aws_key_id test_id
        aws_sec_key test_key
        auto_create_stream true
        log_group_name_key group
        log_stream_name_key stream
      EOC
      d.instance.instance_variable_set(:@logs, client)
      valid_record = {"stream" => "valid_stream", "group" => "valid_group", "message" => "message2"}
      d.run(default_tag: "test") do
        d.feed(event_time, record)
        d.feed(event_time, valid_record)
      end

      requests = client.api_requests
      groups = requests.map {|r| r[:params][:log_group_name] || r[:params][:log_group_name_prefix] }
      assert_equal(["valid_group"], groups.uniq)
      put_requests = requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal([["valid_group", "valid_stream"]], put_requests.map {|r| r[:params].values_at(:log_group_name, :log_stream_name) })
      events = put_requests.flat_map {|r| r[:params][:log_events] }
      assert_equal([valid_record], events.map {|event| JSON.parse(event[:message]) })
      assert(d.logs.any? {|log| log =~ warning })
    end

    data("integer group and stream", {"group" => 123, "stream" => 456})
    data("integer group", {"group" => 123, "stream" => "456"})
    data("integer stream", {"group" => "123", "stream" => 456})
    def test_integer_names_are_converted_to_strings(names)
      client = stubbed_client
      d = create_driver(<<-EOC)
        @type cloudwatch_logs
        region us-east-1
        aws_key_id test_id
        aws_sec_key test_key
        auto_create_stream true
        log_group_name_key group
        log_stream_name_key stream
      EOC
      d.instance.instance_variable_set(:@logs, client)
      record = names.merge("message" => "message1")
      string_record = {"group" => "123", "stream" => "456", "message" => "message2"}
      d.run(default_tag: "test") do
        d.feed(event_time, record)
        d.feed(event_time, string_record)
      end

      put_requests = client.api_requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal([["123", "456"]], put_requests.map {|r| r[:params].values_at(:log_group_name, :log_stream_name) })
      events = put_requests.flat_map {|r| r[:params][:log_events] }
      assert_equal([record, string_record], events.map {|event| JSON.parse(event[:message]) }.sort_by {|r| r["message"] })
    end
  end

  sub_test_case "log_group_aws_tags with placeholders" do
    def stubbed_client
      Aws::CloudWatchLogs::Client.new(
        stub_responses: true,
        region: "us-east-1",
        credentials: Aws::Credentials.new("test_id", "test_key"),
      )
    end

    def run_with_tags(tags)
      client = stubbed_client
      conf = Fluent::Config::Element.new('ROOT', '', {
        "@type" => "cloudwatch_logs",
        "region" => "us-east-1",
        "aws_key_id" => "test_id",
        "aws_sec_key" => "test_key",
        "auto_create_stream" => true,
        "log_group_name" => "group-${tag}",
        "log_stream_name" => "stream",
        "log_group_aws_tags" => tags,
      }, [Fluent::Config::Element.new('buffer', 'tag', {'@type' => 'memory'}, [])])
      d = create_driver(conf)
      d.instance.instance_variable_set(:@logs, client)
      d.run do
        d.feed("app1", event_time, {"message" => "message1"})
        d.feed("app2", event_time, {"message" => "message2"})
      end
      client.api_requests.select {|r| r[:operation_name] == :create_log_group }.map {|r|
        [r[:params][:log_group_name], r[:params][:tags]]
      }.sort_by(&:first)
    end

    def test_values_are_resolved_for_every_chunk
      created = run_with_tags('{"app": "${tag}"}')
      assert_equal([["group-app1", {"app" => "app1"}], ["group-app2", {"app" => "app2"}]], created)
    end

    def test_keys_are_resolved_for_every_chunk
      created = run_with_tags('{"${tag}": "true"}')
      assert_equal([["group-app1", {"app1" => "true"}], ["group-app2", {"app2" => "true"}]], created)
    end

    def test_non_string_values_are_sent_as_strings
      created = run_with_tags('{"cost": 100, "enabled": true, "ratio": 0.5}')
      tags = {"cost" => "100", "enabled" => "true", "ratio" => "0.5"}
      assert_equal([["group-app1", tags], ["group-app2", tags]], created)
    end

    def test_tags_are_not_resolved_for_an_existing_group
      client = stubbed_client
      client.stub_responses(:describe_log_groups, ->(context) {
        {log_groups: [{log_group_name: context.params[:log_group_name_prefix]}]}
      })
      conf = Fluent::Config::Element.new('ROOT', '', {
        "@type" => "cloudwatch_logs",
        "region" => "us-east-1",
        "aws_key_id" => "test_id",
        "aws_sec_key" => "test_key",
        "auto_create_stream" => true,
        "log_group_name_key" => "group",
        "log_stream_name" => "stream",
        "log_group_aws_tags" => '{"LogGroup": "${group}"}',
      }, [Fluent::Config::Element.new('buffer', 'group', {'@type' => 'memory'}, [])])
      d = create_driver(conf)
      d.instance.instance_variable_set(:@logs, client)
      stub.proxy(d.instance).extract_name_placeholders
      dont_allow(d.instance).extract_name_placeholders("${group}", anything)
      d.run(default_tag: "test") do
        d.feed(event_time, {"group" => "/aws/lambda/foo", "message" => "message1"})
      end
      put_requests = client.api_requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal(["/aws/lambda/foo"], put_requests.map {|r| r[:params][:log_group_name] })
    end

    def test_tags_are_not_resolved_when_auto_create_stream_is_false
      client = stubbed_client
      client.stub_responses(:describe_log_groups, ->(context) {
        name = context.params[:log_group_name_prefix]
        {log_groups: name == "present" ? [{log_group_name: name}] : []}
      })
      client.stub_responses(:describe_log_streams, ->(context) {
        {log_streams: [{log_stream_name: context.params[:log_stream_name_prefix]}]}
      })
      conf = Fluent::Config::Element.new('ROOT', '', {
        "@type" => "cloudwatch_logs",
        "region" => "us-east-1",
        "aws_key_id" => "test_id",
        "aws_sec_key" => "test_key",
        "auto_create_stream" => false,
        "log_group_name_key" => "group",
        "log_stream_name" => "stream",
        "log_group_aws_tags" => '{"Source": "${source}"}',
      }, [Fluent::Config::Element.new('buffer', 'source', {'@type' => 'memory'}, [])])
      d = create_driver(conf)
      d.instance.instance_variable_set(:@logs, client)
      stub.proxy(d.instance).extract_name_placeholders
      dont_allow(d.instance).extract_name_placeholders("${source}", anything)
      d.run(default_tag: "test") do
        d.feed(event_time, {"group" => "missing", "source" => "/path", "message" => "message1"})
        d.feed(event_time, {"group" => "present", "source" => "/path", "message" => "message2"})
      end
      put_requests = client.api_requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal(["present"], put_requests.map {|r| r[:params][:log_group_name] })
    end
  end

  sub_test_case "placeholder values that look like paths" do
    def run_with(params, buffer_keys, records, tag: "test")
      client = Aws::CloudWatchLogs::Client.new(
        stub_responses: true,
        region: "us-east-1",
        credentials: Aws::Credentials.new("test_id", "test_key"),
      )
      conf = Fluent::Config::Element.new('ROOT', '', {
        "@type" => "cloudwatch_logs",
        "region" => "us-east-1",
        "aws_key_id" => "test_id",
        "aws_sec_key" => "test_key",
        "auto_create_stream" => true,
      }.merge(params), [Fluent::Config::Element.new('buffer', buffer_keys, {'@type' => 'memory', 'timekey' => 3600}, [])])
      d = create_driver(conf)
      d.instance.instance_variable_set(:@logs, client)
      d.run(default_tag: tag) do
        records.each {|record| d.feed(event_time("2026-06-01 12:00:00 UTC"), record) }
      end
      [client.api_requests, d.logs]
    end

    def test_log_group_and_stream_names
      requests, logs = run_with({"log_group_name" => "${group}", "log_stream_name" => "${stream}"}, "group,stream",
                                [{"group" => "/aws/lambda/foo", "stream" => "/var/log/app.log", "message" => "message1"}])
      put_requests = requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal([["/aws/lambda/foo", "/var/log/app.log"]], put_requests.map {|r| r[:params].values_at(:log_group_name, :log_stream_name) })
      assert_false(logs.any? {|log| log.include?("Invalid path component") })
    end

    def test_with_tag_and_time_placeholders
      requests, _logs = run_with({"log_group_name" => "${group}/${tag}", "log_stream_name" => "%Y-${stream}"}, "tag,time,group,stream",
                                 [{"group" => "/aws/lambda/foo", "stream" => "../app", "message" => "message1"}])
      put_requests = requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal([["/aws/lambda/foo/test", "2026-../app"]], put_requests.map {|r| r[:params].values_at(:log_group_name, :log_stream_name) })
    end

    data("%" => ["100%${stream}", "abc", "100%abc"],
         "%-" => ["100%-${stream}", "abc", "100%-abc"],
         "%0" => ["100%0${stream}", "abc", "100%0abc"],
         "% in the value" => ["${stream}", "100%c", "100%c"])
    def test_percent_before_a_placeholder_with_time_key(data)
      template, stream, expected = data
      requests, _logs = run_with({"log_group_name" => "g", "log_stream_name" => template}, "time,stream",
                                 [{"stream" => stream, "message" => "message1"}])
      put_requests = requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal([expected], put_requests.map {|r| r[:params][:log_stream_name] })
    end

    data("with the field" => {"chunk_id" => "from-record", "message" => "message1"},
         "without the field" => {"message" => "message1"})
    def test_chunk_id_chunk_key_is_the_unique_id(record)
      requests, _logs = run_with({"log_group_name" => "g", "log_stream_name" => "s-${chunk_id}"}, "chunk_id", [record])
      put_requests = requests.select {|r| r[:operation_name] == :put_log_events }
      names = put_requests.map {|r| r[:params][:log_stream_name] }
      assert_equal(1, names.size)
      assert_match(/\As-\h{32}\z/, names.first)
    end

    def test_unknown_placeholder_warning_shows_the_configured_template
      requests, logs = run_with({"log_group_name" => "${group}${unknown}", "log_stream_name" => "s"}, "group",
                                [{"group" => "/aws/lambda/foo", "message" => "message1"}])
      put_requests = requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal(["/aws/lambda/foo"], put_requests.map {|r| r[:params][:log_group_name] })
      assert_true(logs.any? {|log| log.include?("chunk key placeholder 'unknown' not replaced. template:${group}${unknown}") })
      assert_false(logs.any? {|log| log.include?("cloudwatch_logs_chunk_key") })
    end

    def test_tag_placeholder_without_tag_chunk_key_warns_with_the_configured_template
      requests, logs = run_with({"log_group_name" => "${tag}-${group}", "log_stream_name" => "s"}, "group",
                                [{"group" => "app", "message" => "message1"}])
      put_requests = requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal(["${tag}-app"], put_requests.map {|r| r[:params][:log_group_name] })
      warnings = logs.select {|log| log.include?("chunk key placeholder 'tag' not replaced") }
      assert_true(warnings.any?, logs.join)
      assert_true(warnings.all? {|log| log.include?("template:${tag}-${group}") }, warnings.join)
      assert_false(logs.any? {|log| log.include?("cloudwatch_logs_chunk_key") }, logs.join)
    end

    def test_tag_placeholder_used_twice_warns_once
      _requests, logs = run_with({"log_group_name" => "${tag}-${tag}-${group}", "log_stream_name" => "s"}, "group",
                                 [{"group" => "app", "message" => "message1"}])
      warnings = logs.select {|log| log.include?("chunk key placeholder 'tag' not replaced") }
      assert_equal(1, warnings.size, logs.join)
    end

    def test_chunk_id_warning_with_tag_placeholder_shows_the_configured_template
      _requests, logs = run_with({"log_group_name" => "g", "log_stream_name" => "${tag}-${chunk_id}-${chunk_id}"}, "group",
                                 [{"group" => "app", "message" => "message1"}])
      warnings = logs.select {|log| log.include?("chunk key placeholder 'chunk_id' not replaced") }
      assert_true(warnings.any?, logs.join)
      assert_true(warnings.all? {|log| log.include?("template:${tag}-${chunk_id}-${chunk_id}") }, warnings.join)
    end

    data("${tag}" => [{"log_group_name" => "${tag}", "log_stream_name" => "stream"}, "/aws/lambda/foo", "stream"],
         "${tag} in the stream" => [{"log_group_name" => "group", "log_stream_name" => "${tag}"}, "group", "/aws/lambda/foo"],
         "${tag[n]}" => [{"log_group_name" => "${tag[0]}-${tag[-1]}", "log_stream_name" => "stream"}, "/aws/lambda/foo-/aws/lambda/foo", "stream"])
    def test_tag_that_looks_like_a_path(data)
      params, group, stream = data
      requests, logs = run_with(params, "tag", [{"message" => "message1"}], tag: "/aws/lambda/foo")
      put_requests = requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal([[group, stream]], put_requests.map {|r| r[:params].values_at(:log_group_name, :log_stream_name) })
      assert_false(logs.any? {|log| log.include?("Invalid path component") }, logs.join)
    end

    data("absolute path" => "/aws.lambda.foo",
         "Windows drive" => "c:app.lambda.foo")
    def test_tag_parts_that_look_like_paths(tag)
      requests, logs = run_with({"log_group_name" => "/app/${tag[1]}", "log_stream_name" => "${tag[-1]}",
                                 "log_group_aws_tags" => '{"Source": "${tag}"}'}, "tag",
                                [{"message" => "message1"}], tag: tag)
      put_requests = requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal([["/app/lambda", "foo"]], put_requests.map {|r| r[:params].values_at(:log_group_name, :log_stream_name) })
      create_requests = requests.select {|r| r[:operation_name] == :create_log_group }
      assert_equal([{"Source" => tag}], create_requests.map {|r| r[:params][:tags] })
      assert_false(logs.any? {|log| log.include?("Invalid path component") }, logs.join)
    end

    def test_tag_with_time_and_chunk_key_placeholders
      requests, _logs = run_with({"log_group_name" => "${tag}/${group}", "log_stream_name" => "%Y-${tag[1]}"}, "tag,time,group",
                                 [{"group" => "/var/log", "message" => "message1"}], tag: "/aws.lambda")
      put_requests = requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal([["/aws.lambda//var/log", "2026-lambda"]], put_requests.map {|r| r[:params].values_at(:log_group_name, :log_stream_name) })
    end

    data("whole name" => ["${dest_${tag[-1]}}", "frontend"],
         "with a prefix" => ["s-${dest_${tag[-1]}}", "s-frontend"])
    def test_tag_part_in_chunk_key_name(data)
      template, stream = data
      requests, logs = run_with({"log_group_name" => "group", "log_stream_name" => template}, "tag,dest_web",
                                [{"dest_web" => "frontend", "message" => "message1"}], tag: "app.web")
      put_requests = requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal([["group", stream]], put_requests.map {|r| r[:params].values_at(:log_group_name, :log_stream_name) })
      assert_false(logs.any? {|log| log.include?("not replaced") }, logs.join)
    end

    data("a tag that looks like a path" => ["/aws/lambda/foo", "/aws/lambda/foo-"],
         "a tag that does not" => ["app.web", "app.web-"])
    def test_tag_index_out_of_range_is_removed(data)
      tag, group = data
      requests, logs = run_with({"log_group_name" => "${tag}-${tag[5]}", "log_stream_name" => "stream"}, "tag",
                                [{"message" => "message1"}], tag: tag)
      put_requests = requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal([group], put_requests.map {|r| r[:params][:log_group_name] })
      assert_false(logs.any? {|log| log.include?("not replaced") }, logs.join)
    end

    def test_tag_with_invalid_utf8_and_names_without_tag
      requests, logs = run_with({"log_group_name" => "group", "log_stream_name" => "stream"}, "tag",
                                [{"message" => "message1"}], tag: "app.\xFF")
      put_requests = requests.select {|r| r[:operation_name] == :put_log_events }
      assert_equal([["group", "stream"]], put_requests.map {|r| r[:params].values_at(:log_group_name, :log_stream_name) })
      assert_false(logs.any? {|log| log.include?("invalid byte sequence") }, logs.join)
    end

    def test_log_group_aws_tags_value_with_slash
      requests, _logs = run_with({"log_group_name_key" => "group", "log_stream_name" => "stream", "log_group_aws_tags" => '{"LogGroup": "${group}"}'}, "group",
                                 [{"group" => "/aws/lambda/foo", "message" => "message1"}])
      created = requests.select {|r| r[:operation_name] == :create_log_group }
      assert_equal([["/aws/lambda/foo", {"LogGroup" => "/aws/lambda/foo"}]], created.map {|r| r[:params].values_at(:log_group_name, :tags) })
    end
  end

  sub_test_case "retention_in_days_key" do
    def run_with_retention(value)
      client = Aws::CloudWatchLogs::Client.new(
        stub_responses: true,
        region: "us-east-1",
        credentials: Aws::Credentials.new("test_id", "test_key"),
      )
      d = create_driver(<<-EOC)
        @type cloudwatch_logs
        region us-east-1
        aws_key_id test_id
        aws_sec_key test_key
        auto_create_stream true
        log_group_name test_group
        log_stream_name test_stream
        retention_in_days_key retention
      EOC
      d.instance.instance_variable_set(:@logs, client)
      d.run(default_tag: "test") do
        d.feed(event_time, {"retention" => value, "message" => "message1"})
      end
      requests = client.api_requests
      [
        requests.select {|r| r[:operation_name] == :put_retention_policy }.map {|r| r[:params][:retention_in_days] },
        requests.count {|r| r[:operation_name] == :put_log_events },
        d.logs,
      ]
    end

    data("integer", [7, [7]])
    data("string", ["7", [7]])
    def test_retention_is_sent_as_integer(data)
      value, expected = data
      retentions, puts, _ = run_with_retention(value)
      assert_equal(expected, retentions)
      assert_equal(1, puts)
    end

    data("not a number", "a week")
    data("float string", "7.5")
    data("hash", {"days" => 7})
    def test_invalid_retention_is_skipped(value)
      retentions, puts, logs = run_with_retention(value)
      assert_equal([], retentions)
      assert_equal(1, puts)
      assert(logs.any? {|log| log.include?("failed to set retention policy for Log group 'test_group'") && log.include?("(retention_in_days=#{value.inspect})") })
    end
  end

  sub_test_case "log_group_aws_tags_key" do
    def run_with_record_tags(tags, remove: false)
      client = Aws::CloudWatchLogs::Client.new(
        stub_responses: true,
        region: "us-east-1",
        credentials: Aws::Credentials.new("test_id", "test_key"),
      )
      d = create_driver(<<-EOC)
        @type cloudwatch_logs
        region us-east-1
        aws_key_id test_id
        aws_sec_key test_key
        auto_create_stream true
        log_group_name test_group
        log_stream_name test_stream
        log_group_aws_tags_key tags
        remove_log_group_aws_tags_key #{remove}
        <buffer>
          disable_chunk_backup true
        </buffer>
      EOC
      d.instance.instance_variable_set(:@logs, client)
      d.run(default_tag: "test") do
        d.feed(event_time, {"tags" => tags, "message" => "message1"})
      end
      requests = client.api_requests
      [
        requests.select {|r| r[:operation_name] == :create_log_group }.map {|r| r[:params][:tags] },
        requests.count {|r| r[:operation_name] == :put_log_events },
        d.logs,
      ]
    end

    data("kept in the record", false)
    data("removed from the record", true)
    def test_non_string_tags_are_sent_as_strings(remove)
      created, puts = run_with_record_tags({"team" => "web", "cost_center" => 1234, "enabled" => true, 42 => "answer"}, remove: remove)
      assert_equal([{"team" => "web", "cost_center" => "1234", "enabled" => "true", "42" => "answer"}], created)
      assert_equal(1, puts)
    end

    TAG_PATTERN = /\A[\p{L}\p{Z}\p{N}_.:\/=+\-@]*\z/

    def stub_tag_validation(client)
      client.stub_responses(:create_log_group, ->(context) {
        tags = context.params[:tags] || {}
        if tags.any? {|k, v| k !~ TAG_PATTERN || v !~ TAG_PATTERN }
          "InvalidParameterException"
        else
          {}
        end
      })
    end

    def run_with_tag_validation(config, records)
      client = Aws::CloudWatchLogs::Client.new(
        stub_responses: true,
        region: "us-east-1",
        credentials: Aws::Credentials.new("test_id", "test_key"),
      )
      stub_tag_validation(client)
      d = create_driver(<<-EOC)
        @type cloudwatch_logs
        region us-east-1
        aws_key_id test_id
        aws_sec_key test_key
        auto_create_stream true
        log_stream_name test_stream
        #{config}
        <buffer>
          disable_chunk_backup true
        </buffer>
      EOC
      d.instance.instance_variable_set(:@logs, client)
      d.run(default_tag: "test") do
        records.each {|record| d.feed(event_time, record) }
      end
      requests = client.api_requests
      [
        requests.select {|r| r[:operation_name] == :create_log_group }.map {|r| r[:params].values_at(:log_group_name, :tags) },
        requests.select {|r| r[:operation_name] == :put_log_events }.map {|r| r[:params][:log_group_name] },
        d.logs,
      ]
    end

    data("object value", {"team" => {"name" => "web"}})
    data("array value", {"team" => ["web", "api"]})
    data("null key", {nil => "web"})
    data("number", 1234)
    data("true", true)
    data("false", false)
    data("string", "team=web")
    data("empty array", [])
    def test_tags_rejected_by_the_sdk_create_the_log_group_without_tags(tags)
      created, puts, logs = run_with_record_tags(tags)
      assert_equal([nil], created)
      assert_equal(1, puts)
      assert(logs.any? {|log| log.include?("failed to create log group 'test_group' with tags, retrying without tags") }, logs.join)
    end

    def test_tags_rejected_by_the_service_do_not_block_other_log_groups
      created, puts, logs = run_with_tag_validation(
        "log_group_name_key group\nlog_group_aws_tags_key tags",
        [
          {"group" => "app-a", "tags" => {"owner" => "a,b", "cost_center" => 1234}, "message" => "message1"},
          {"group" => "app-b", "tags" => {"team" => "web"}, "message" => "message2"},
        ])
      assert_equal([["app-a", {"owner" => "a,b", "cost_center" => "1234"}], ["app-a", nil], ["app-b", {"team" => "web"}]], created)
      assert_equal(["app-a", "app-b"], puts.sort)
      assert(logs.any? {|log| log.include?("failed to create log group 'app-a' with tags") && log.include?("a,b") }, logs.join)
    end

    def test_log_group_aws_tags_rejected_by_the_service_create_the_log_group_without_tags
      created, puts, logs = run_with_tag_validation(
        "log_group_name test_group\nlog_group_aws_tags {\"owner\": \"a,b\"}",
        [{"message" => "message1"}])
      assert_equal([["test_group", {"owner" => "a,b"}], ["test_group", nil]], created)
      assert_equal(["test_group"], puts)
      assert(logs.any? {|log| log.include?("failed to create log group 'test_group' with tags") }, logs.join)
    end

    def test_valid_tags_are_sent_once
      created, puts, logs = run_with_tag_validation(
        "log_group_name test_group\nlog_group_aws_tags_key tags",
        [{"tags" => {"team" => "web"}, "message" => "message1"}])
      assert_equal([["test_group", {"team" => "web"}]], created)
      assert_equal(["test_group"], puts)
      assert_false(logs.any? {|log| log.include?("retrying without tags") }, logs.join)
    end

    def run_with_failing_create_log_group(config)
      client = Aws::CloudWatchLogs::Client.new(
        stub_responses: true,
        region: "us-east-1",
        credentials: Aws::Credentials.new("test_id", "test_key"),
      )
      client.stub_responses(:create_log_group, "InvalidParameterException")
      d = create_driver(<<-EOC)
        @type cloudwatch_logs
        region us-east-1
        aws_key_id test_id
        aws_sec_key test_key
        auto_create_stream true
        log_group_name test_group
        log_stream_name test_stream
        #{config}
        <buffer>
          disable_chunk_backup true
        </buffer>
      EOC
      d.instance.instance_variable_set(:@logs, client)
      assert_raise(Aws::CloudWatchLogs::Errors::InvalidParameterException) do
        d.run(default_tag: "test") do
          d.feed(event_time, {"tags" => {"team" => "web"}, "message" => "message1"})
        end
      end
      requests = client.api_requests
      [
        requests.select {|r| r[:operation_name] == :create_log_group }.map {|r| r[:params][:tags] },
        requests.count {|r| r[:operation_name] == :put_log_events },
      ]
    end

    def test_invalid_parameter_without_tags_still_fails
      created, puts = run_with_failing_create_log_group("")
      assert_equal([nil], created)
      assert_equal(0, puts)
    end

    data("log_group_aws_tags_key", "log_group_aws_tags_key tags")
    data("log_group_aws_tags", "log_group_aws_tags {\"team\": \"web\"}")
    def test_invalid_parameter_unrelated_to_tags_still_fails(config)
      created, puts = run_with_failing_create_log_group(config)
      assert_equal([{"team" => "web"}, nil], created)
      assert_equal(0, puts)
    end

    def run_with_sdk_rejected_tags_and_untagged_response(response)
      client = Aws::CloudWatchLogs::Client.new(
        stub_responses: true,
        region: "us-east-1",
        credentials: Aws::Credentials.new("test_id", "test_key"),
      )
      client.stub_responses(:create_log_group, response)
      d = create_driver(<<-EOC)
        @type cloudwatch_logs
        region us-east-1
        aws_key_id test_id
        aws_sec_key test_key
        auto_create_stream true
        log_group_name test_group
        log_stream_name test_stream
        log_group_aws_tags_key tags
        <buffer>
          disable_chunk_backup true
        </buffer>
      EOC
      d.instance.instance_variable_set(:@logs, client)
      d.run(default_tag: "test") do
        d.feed(event_time, {"tags" => {"team" => {"name" => "web"}}, "message" => "message1"})
      end
      requests = client.api_requests
      [
        d.logs,
        requests.select {|r| r[:operation_name] == :create_log_group }.map {|r| r[:params][:tags] },
        requests.count {|r| r[:operation_name] == :put_log_events },
      ]
    end

    data("AccessDeniedException", "AccessDeniedException")
    data("ThrottlingException", "ThrottlingException")
    data("InvalidParameterException", "InvalidParameterException")
    data("NetworkingError", Seahorse::Client::NetworkingError.new(Errno::ECONNRESET.new))
    def test_original_argument_error_is_raised_when_create_without_tags_fails(response)
      logs, created, puts = run_with_sdk_rejected_tags_and_untagged_response(response)
      unrecoverable = logs.select {|log| log.include?("got unrecoverable error in primary") }
      assert_equal(1, unrecoverable.size, logs.join)
      assert_match(/error_class=ArgumentError error="expected params\[:tags\]/, unrecoverable.first)
      assert_false(logs.any? {|log| log.include?("failed to flush the buffer") }, logs.join)
      assert_equal([nil], created)
      assert_equal(0, puts)
    end

    def test_already_existing_log_group_after_tags_rejected_by_the_sdk
      logs, created, puts = run_with_sdk_rejected_tags_and_untagged_response("ResourceAlreadyExistsException")
      assert_false(logs.any? {|log| log.include?("unrecoverable error") }, logs.join)
      assert_equal([nil], created)
      assert_equal(1, puts)
    end
  end

  sub_test_case "log group created by another worker after the existence check" do
    data("log stream found", [{log_stream_name: "stream"}])
    data("log stream created after its check too", [])
    def test_events_are_sent(log_streams)
      client = Aws::CloudWatchLogs::Client.new(
        stub_responses: {
          create_log_group: "ResourceAlreadyExistsException",
          create_log_stream: "ResourceAlreadyExistsException",
          describe_log_streams: {log_streams: log_streams},
        },
        region: "us-east-1",
        credentials: Aws::Credentials.new("test", "test"),
      )
      d = create_driver(<<-EOC)
        region us-east-1
        aws_key_id test
        aws_sec_key test
        log_group_name group
        log_stream_name stream
        auto_create_stream true
      EOC
      d.instance.instance_variable_set(:@logs, client)

      d.run(default_tag: "test") do
        d.feed(event_time, {"message" => "message1"})
      end

      puts = client.api_requests.select {|r| r[:operation_name] == :put_log_events }.map {|r| r[:params] }
      assert_equal([["group", "stream", 1]], puts.map {|r| [r[:log_group_name], r[:log_stream_name], r[:log_events].size] })
      assert_equal(log_streams.empty? ? 1 : 0, client.api_requests.count {|r| r[:operation_name] == :create_log_stream })
    end
  end

  private
  def default_config
    <<-EOC
@type cloudwatch_logs
auto_create_stream true
#{aws_key_id}
#{aws_sec_key}
#{region}
#{endpoint}
    EOC
  end

  def create_driver(conf = nil)
    unless conf
      conf = <<-EOC
#{default_config}
log_group_name #{log_group_name}
log_stream_name #{log_stream_name}
@log_level debug
      EOC
    end
    Fluent::Test::Driver::Output.new(Fluent::Plugin::CloudwatchLogsOutput).configure(conf)
  end
end
