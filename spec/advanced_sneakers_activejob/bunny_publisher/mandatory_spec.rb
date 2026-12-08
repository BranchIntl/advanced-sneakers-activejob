# frozen_string_literal: true

describe AdvancedSneakersActiveJob::BunnyPublisher::Mandatory do
  describe '#wait_for_unrouted_messages_processing' do
    let(:log) { StringIO.new }
    let(:connection) { instance_double(Bunny::Session, blocked?: true, logger: Logger.new(log)) }
    let(:channel) { instance_double(Bunny::Channel, open?: true) }
    let(:publisher) do
      Class.new(AdvancedSneakersActiveJob::BunnyPublisher::Base) do
        include AdvancedSneakersActiveJob::BunnyPublisher::Mandatory
      end.new(connection: connection, exchange: 'x')
    end

    before do
      publisher.instance_variable_set(:@channel, channel)
      # A blocked broker does not reply to basic.qos.
      allow(channel).to receive(:basic_qos) { sleep 1 }
    end

    # The at_exit hook of the publisher returns at once when it has no channel.
    after { publisher.instance_variable_set(:@channel, nil) }

    def wait_for_unrouted_messages_processing
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      publisher.send(:wait_for_unrouted_messages_processing, timeout: 0.3)
      Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
    end

    it 'does not wait for a blocked broker and does not log lost messages when it has none' do
      expect(wait_for_unrouted_messages_processing).to be < 0.1
      expect(log.string).to be_empty
    end

    it 'logs lost messages when an unrouted message is not published again in time' do
      publisher.send(:returned_messages) << ['message', { routing_key: 'q' }]

      wait_for_unrouted_messages_processing

      expect(log.string).to include('Some unrouted messages are lost on process exit!')
    end
  end
end
