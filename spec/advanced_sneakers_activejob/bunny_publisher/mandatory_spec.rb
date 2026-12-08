# frozen_string_literal: true

describe AdvancedSneakersActiveJob::BunnyPublisher::Mandatory do
  describe '#wait_for_unrouted_messages_processing' do
    let(:log) { StringIO.new }
    let(:blocked) { false }
    let(:connection) { instance_double(Bunny::Session, blocked?: blocked, logger: Logger.new(log)) }
    let(:channel) { instance_double(Bunny::Channel, open?: true) }
    let(:publisher) do
      Class.new(AdvancedSneakersActiveJob::BunnyPublisher::Base) do
        include AdvancedSneakersActiveJob::BunnyPublisher::Mandatory
      end.new(connection: connection, exchange: 'x')
    end

    before do
      publisher.instance_variable_set(:@channel, channel)
      allow(channel).to receive(:basic_qos)
    end

    # The at_exit hook of the publisher returns at once when it has no channel.
    after { publisher.instance_variable_set(:@channel, nil) }

    def wait_for_unrouted_messages_processing
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      publisher.send(:wait_for_unrouted_messages_processing, timeout: 0.3)
      Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
    end

    it 'does not log lost messages when it has none' do
      wait_for_unrouted_messages_processing

      expect(log.string).to be_empty
    end

    it 'does not log lost messages when basic.qos does not return in time and it has none' do
      allow(channel).to receive(:basic_qos) { sleep 1 }

      wait_for_unrouted_messages_processing

      expect(log.string).to be_empty
    end

    it 'logs lost messages when an unrouted message is not published again in time' do
      publisher.send(:returned_messages) << ['message', { routing_key: 'q' }]

      wait_for_unrouted_messages_processing

      expect(log.string).to include('Some unrouted messages are lost on process exit!')
    end

    context 'when the broker blocked the connection' do
      let(:blocked) { true }

      it 'does not wait for a reply and logs that messages are lost' do
        allow(channel).to receive(:basic_qos) { sleep 1 }

        expect(wait_for_unrouted_messages_processing).to be < 0.1
        expect(log.string).to include('Some unrouted messages are lost on process exit!')
      end
    end

    it 'logs lost messages when the broker blocks the connection while it waits for basic.qos' do
      allow(channel).to receive(:basic_qos) do
        allow(connection).to receive(:blocked?).and_return(true)
        sleep 1
      end

      wait_for_unrouted_messages_processing

      expect(log.string).to include('Some unrouted messages are lost on process exit!')
    end
  end
end
