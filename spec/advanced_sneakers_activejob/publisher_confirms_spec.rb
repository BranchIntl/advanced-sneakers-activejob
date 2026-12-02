# frozen_string_literal: true

require 'logger'

describe AdvancedSneakersActiveJob::PublisherConfirms do
  # A stand-in for AdvancedSneakersActiveJob::BunnyPublisher::Base with the hooks the module overrides.
  let(:base_class) do
    Class.new do
      attr_accessor :connection, :channel, :next_channel, :log, :published

      def initialize(**_options)
        @published = 0
      end

      # Like AdvancedSneakersActiveJob::BunnyPublisher::Base#publish without the mutex and the callbacks.
      def publish(message, options = {})
        @message = message
        @message_options = options

        with_errors_handling do
          ensure_connection!
          @published += 1
        end
      ensure
        @message = @message_options = nil
      end

      def republish(message, options = {})
        @unrouted_message_processing = true
        publish(message, options)
      ensure
        @unrouted_message_processing = false
      end

      def call_reset_exchange!
        reset_exchange!
      end

      private

      attr_reader :message_options

      def ensure_connection!; end

      def reset_exchange!
        @channel = next_channel
      end

      def with_errors_handling
        yield
      end

      def logger
        @logger ||= Logger.new(log)
      end
    end
  end

  let(:publisher_class) { Class.new(base_class).tap { |klass| klass.include(described_class) } }
  let(:transport) { Object.new }
  let(:connection) { Struct.new(:transport).new(transport) }
  let(:channel) { fake_channel }
  let(:log) { StringIO.new }
  let(:publisher_confirms) { true }

  let(:publisher) do
    publisher_class.new(publisher_confirms: publisher_confirms).tap do |publisher|
      publisher.connection = connection
      publisher.channel = channel
      publisher.log = log
    end
  end

  def fake_channel
    instance_double(Bunny::Channel, open?: true, using_publisher_confirmations?: true, confirm_select: nil, wait_for_confirms: true)
  end

  def publish
    publisher.publish('message', routing_key: 'orders')
  end

  context 'when publisher confirms are off' do
    let(:publisher_confirms) { false }

    it 'publishes once and does not wait for a confirm' do
      publish

      expect(publisher.published).to eq(1)
      expect(channel).not_to have_received(:wait_for_confirms)
      expect(channel).not_to have_received(:confirm_select)
    end
  end

  context 'when the broker confirms the message' do
    it 'publishes once and waits for one confirm' do
      publish

      expect(publisher.published).to eq(1)
      expect(channel).to have_received(:wait_for_confirms).once
      expect(log.string).to be_empty
    end
  end

  context 'when the channel is not in confirm mode yet' do
    before { allow(channel).to receive(:using_publisher_confirmations?).and_return(false) }

    it 'enables confirm mode before it publishes' do
      publish

      expect(channel).to have_received(:confirm_select)
    end
  end

  context 'when the publisher replaces its channel' do
    let(:new_channel) { fake_channel }

    before do
      allow(new_channel).to receive(:using_publisher_confirmations?).and_return(false)
      publisher.next_channel = new_channel
    end

    it 'enables confirm mode on the new channel' do
      publisher.call_reset_exchange!

      expect(new_channel).to have_received(:confirm_select)
    end
  end

  {
    'the broker sends basic.nack' => ->(channel) { allow(channel).to receive(:wait_for_confirms).and_return(false, true) },
    'the wait times out' => lambda { |channel|
      calls = 0
      allow(channel).to receive(:wait_for_confirms) do
        calls += 1
        raise Timeout::Error if calls == 1

        true
      end
    },
    'the channel is closed during the wait' => lambda { |channel|
      calls = 0
      allow(channel).to receive(:wait_for_confirms) do
        calls += 1
        raise Bunny::ChannelAlreadyClosed.new('closed', channel) if calls == 1

        true
      end
    }
  }.each do |failure, stub|
    context "when #{failure} once" do
      before { instance_exec(channel, &stub) }

      it 'publishes the message again and logs a warning' do
        publish

        expect(publisher.published).to eq(2)
        expect(log.string).to include('broker did not confirm message with routing_key [orders]')
        expect(log.string).to include('attempt 1 of 3')
      end
    end
  end

  context 'when the connection recovered between the publish and the confirm' do
    before do
      calls = 0
      allow(channel).to receive(:wait_for_confirms) do
        calls += 1
        # Bunny cleared the unconfirmed set during the recovery, so the wait returns true.
        connection.transport = Object.new if calls == 1
        true
      end
    end

    it 'does not trust the confirm and publishes the message again' do
      publish

      expect(publisher.published).to eq(2)
      expect(log.string).to include('connection recovered before the confirm')
    end
  end

  context 'when no attempt is confirmed' do
    before { allow(channel).to receive(:wait_for_confirms).and_raise(Timeout::Error) }

    it 'raises PublishNotConfirmed after config.publisher_confirm_attempts publishes' do
      expect { publish }.to raise_error(AdvancedSneakersActiveJob::PublishNotConfirmed, /after 3 attempts \(last failure: Timeout::Error\)/)
      expect(publisher.published).to eq(3)
    end

    context 'with publisher_confirm_attempts set to 1', with_config: { publisher_confirm_attempts: 1 } do
      it 'raises after one publish' do
        expect { publish }.to raise_error(AdvancedSneakersActiveJob::PublishNotConfirmed)
        expect(publisher.published).to eq(1)
      end
    end

    it 'logs an error instead of raising in the background republish of an unrouted message' do
      expect { publisher.republish('message', routing_key: 'orders') }.not_to raise_error
      expect(publisher.published).to eq(3)
      expect(log.string).to include('ERROR').and include('after 3 attempts')
    end
  end

  describe AdvancedSneakersActiveJob::PublishNotConfirmed do
    it 'is not an ActiveJob::EnqueueError, which #perform_later would swallow' do
      require 'active_job'
      require 'active_job/enqueuing'

      expect(described_class.ancestors).not_to include(ActiveJob::EnqueueError)
      expect(described_class.ancestors).to include(AdvancedSneakersActiveJob::PublishError)
    end
  end

  describe 'AdvancedSneakersActiveJob.shutdown' do
    let(:names) { AdvancedSneakersActiveJob::MEMOIZED_PUBLISHERS }
    let(:doubles) { names.to_h { |name| [name, instance_double(AdvancedSneakersActiveJob::BunnyPublisher::Base, close: nil)] } }

    around do |example|
      previous = names.to_h { |name| [name, AdvancedSneakersActiveJob.instance_variable_get(:"@#{name}")] }
      example.run
    ensure
      previous.each { |name, value| AdvancedSneakersActiveJob.instance_variable_set(:"@#{name}", value) }
    end

    it 'closes and forgets the confirming publishers too' do
      doubles.each { |name, publisher| AdvancedSneakersActiveJob.instance_variable_set(:"@#{name}", publisher) }

      AdvancedSneakersActiveJob.shutdown

      expect(names).to include(:confirming_publisher, :confirming_delayed_publisher, :confirming_leveled_delayed_publisher)
      expect(doubles.values).to all(have_received(:close))
      expect(names.map { |name| AdvancedSneakersActiveJob.instance_variable_get(:"@#{name}") }).to all(be_nil)
    end
  end

  it 'is included in every publisher' do
    expect([
             AdvancedSneakersActiveJob::Publisher,
             AdvancedSneakersActiveJob::DelayedPublisher,
             AdvancedSneakersActiveJob::LeveledDelayedPublisher
           ]).to all(include(described_class))
  end
end
