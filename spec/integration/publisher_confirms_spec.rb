# frozen_string_literal: true

describe 'Publisher confirms', :rabbitmq do
  before { cleanup_logs }

  context 'when an immediate job opts in' do
    subject do
      in_app_process(adapter: :advanced_sneakers) do
        AdvancedSneakersActiveJob.configure { |c| c.publisher_confirms = true }
        CustomQueueJob.perform_later('confirmed immediate job')

        Rails.logger.info(
          "confirm modes: publisher=#{AdvancedSneakersActiveJob.instance_variable_get(:@publisher)&.channel&.using_publisher_confirmations?.inspect} " \
          "confirming_publisher=#{AdvancedSneakersActiveJob.confirming_publisher.channel.using_publisher_confirmations?.inspect}"
        )
      end
    end

    it 'publishes through the confirming publisher, and the mandatory republish still delivers the unrouted message' do
      subject

      expect_logs name: 'rails', to_include: 'confirm modes: publisher=nil confirming_publisher=true'
      expect(rabbitmq_messages('custom').first['payload']).to include('confirmed immediate job')
      expect_logs name: 'rails', to_exclude: 'did not confirm'
    end
  end

  context 'when a legacy delayed job opts in' do
    subject do
      in_app_process(adapter: :advanced_sneakers) do
        AdvancedSneakersActiveJob.configure { |c| c.publisher_confirms = true }
        CustomQueueJob.set(wait: 5.minutes).perform_later('confirmed legacy delayed job')

        Rails.logger.info(
          "confirm modes: delayed_publisher=#{AdvancedSneakersActiveJob.instance_variable_get(:@delayed_publisher)&.channel&.using_publisher_confirmations?.inspect} " \
          "confirming_delayed_publisher=#{AdvancedSneakersActiveJob.confirming_delayed_publisher.channel.using_publisher_confirmations?.inspect}"
        )
      end
    end

    it 'publishes through the confirming delayed publisher' do
      subject

      expect_logs name: 'rails', to_include: 'confirm modes: delayed_publisher=nil confirming_delayed_publisher=true'
      expect(rabbitmq_messages('delayed:300').first['payload']).to include('confirmed legacy delayed job')
      expect_logs name: 'rails', to_exclude: 'did not confirm'
    end
  end

  context 'when a leveled delayed job opts in' do
    subject do
      in_app_process(adapter: :advanced_sneakers) do
        AdvancedSneakersActiveJob.configure do |c|
          c.publisher_confirms = true
          c.delayed_delivery = :leveled
        end

        topology_connection = Bunny.new(ENV.fetch('RABBITMQ_URL')).start
        AdvancedSneakersActiveJob.leveled_delayed_publisher.declare_topology!(topology_connection.create_channel)
        topology_connection.close

        CustomQueueJob.set(wait: 100.seconds).perform_later('confirmed leveled delayed job')

        Rails.logger.info(
          'confirm modes: confirming_leveled_delayed_publisher=' \
          "#{AdvancedSneakersActiveJob.confirming_leveled_delayed_publisher.channel.using_publisher_confirmations?.inspect}"
        )
      end
    end

    it 'publishes through the confirming leveled publisher' do
      subject

      expect_logs name: 'rails', to_include: 'confirm modes: confirming_leveled_delayed_publisher=true'
      # A delay of 64..127 seconds goes to the level 6 queue first.
      expect(rabbitmq_messages('delay.level.06').first['payload']).to include('confirmed leveled delayed job')
      expect_logs name: 'rails', to_exclude: 'did not confirm'
    end
  end

  context 'when only some jobs opt in' do
    subject do
      in_app_process(adapter: :advanced_sneakers) do
        AdvancedSneakersActiveJob.configure do |c|
          c.publisher_confirms = ->(job) { job.arguments.first == 'confirm me' }
        end

        CustomQueueJob.perform_later('confirm me')
        CustomQueueJob.perform_later('do not confirm me')

        Rails.logger.info(
          "confirm modes: publisher=#{AdvancedSneakersActiveJob.publisher.channel.using_publisher_confirmations?.inspect} " \
          "confirming_publisher=#{AdvancedSneakersActiveJob.confirming_publisher.channel.using_publisher_confirmations?.inspect}"
        )
      end
    end

    it 'keeps the old publisher, without confirm mode, for the other jobs' do
      subject

      expect_logs name: 'rails', to_include: 'confirm modes: publisher=false confirming_publisher=true'
      payloads = rabbitmq_messages('custom', count: 2).map { |message| message['payload'] }
      expect(payloads).to contain_exactly(include('"confirm me"'), include('do not confirm me'))
    end
  end

  context 'when perform_all_later enqueues a batch of a job class that opts in' do
    subject do
      in_app_process(adapter: :advanced_sneakers) do
        CustomQueueJob.publisher_confirms = true
        jobs = Array.new(5) { |index| CustomQueueJob.new("batch job #{index}") }

        ActiveJob.perform_all_later(jobs)

        Rails.logger.info(
          "batch: enqueued=#{jobs.count(&:successfully_enqueued?)} " \
          "confirm modes: publisher=#{AdvancedSneakersActiveJob.instance_variable_get(:@publisher).inspect} " \
          "confirming_publisher=#{AdvancedSneakersActiveJob.confirming_publisher.channel.using_publisher_confirmations?.inspect}"
        )
      end
    end

    it 'publishes every job through the confirming publisher and marks them as enqueued' do
      subject

      expect_logs name: 'rails', to_include: 'batch: enqueued=5 confirm modes: publisher=nil confirming_publisher=true'
      payloads = rabbitmq_messages('custom', count: 5).map { |message| message['payload'] }
      expect(payloads.size).to eq(5)
      expect(payloads).to all(include('batch job'))
      expect_logs name: 'rails', to_exclude: 'did not confirm'
    end
  end
end
