# frozen_string_literal: true

describe AdvancedSneakersActiveJob::BunnyPublisher::Base do
  describe '#wait_until_channel_recovered' do
    let(:connection) do
      instance_double(
        Bunny::Session,
        automatically_recover?: true,
        should_retry_recovery?: true,
        recovering_from_network_failure?: true,
        heartbeat: 5,
        heartbeat_timeout: 5
      )
    end
    let(:channel) { instance_double(Bunny::Channel, id: 3, closed?: true) }
    let(:publisher) { described_class.new(connection: connection, exchange: 'x') }

    before do
      publisher.instance_variable_set(:@channel, channel)
      allow(connection).to receive(:find_channel).with(3).and_return(channel)
    end

    def wait_until_channel_recovered
      publisher.send(:wait_until_channel_recovered)
    end

    it 'waits until Bunny reopens the channel during the recovery' do
      allow(channel).to receive(:closed?).and_return(true, true, false)

      expect(wait_until_channel_recovered).to be(true)
    end

    it 'does not wait for a channel that the broker closed, because Bunny does not reopen it' do
      allow(connection).to receive(:find_channel).with(3).and_return(nil)

      expect(wait_until_channel_recovered).to be(false)
    end

    it 'does not wait when the connection does not recover' do
      allow(connection).to receive(:should_retry_recovery?).and_return(false)

      expect(wait_until_channel_recovered).to be(false)
    end

    it 'stops waiting when the recovery ends and the channel is still closed' do
      allow(connection).to receive(:recovering_from_network_failure?).and_return(true, false)

      expect(wait_until_channel_recovered).to be(false)
    end
  end

  describe '#publish while the connection does not recover' do
    let(:logger) { Logger.new(IO::NULL) }
    let(:connection) do
      instance_double(
        Bunny::Session,
        automatically_recover?: true,
        should_retry_recovery?: true,
        recovering_from_network_failure?: true,
        status: :disconnected,
        closed?: false,
        network_recovery_interval: 0.01,
        logger: logger
      )
    end
    let(:channel) { instance_double(Bunny::Channel, id: 3, closed?: true) }
    let(:exchange) { instance_double(Bunny::Exchange) }
    let(:publisher) { described_class.new(connection: connection, exchange: 'x') }
    let(:limit) { 0.4 }

    before do
      publisher.instance_variable_set(:@channel, channel)
      publisher.instance_variable_set(:@exchange, exchange)
      allow(connection).to receive(:find_channel).with(3).and_return(channel)
      allow(connection).to receive(:create_channel).and_raise(RuntimeError, 'this connection is not open')
      allow(exchange).to receive(:publish).and_raise(Bunny::ChannelAlreadyClosed.new('closed', channel))
      allow(publisher).to receive(:recovery_timeout).and_return(limit / 2)
      # The connection fails after the publisher checked it.
      allow(publisher).to receive(:connection_open?).and_return(true, false)
    end

    it 'waits for the recovery once, and not again for each step of the publish' do
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      expect { publisher.publish('message', routing_key: 'q') }.to raise_error(Timeout::Error)
      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < limit * 1.5
    end

    it 'counts the wait for the lock in the limit of each publish call' do
      allow(publisher).to receive(:connection_open?).and_return(false)

      durations = Array.new(3) do
        Thread.new do
          started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
          expect { publisher.publish('message', routing_key: 'q') }.to raise_error(Timeout::Error)
          Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
        end
      end.map(&:value)

      expect(durations.max).to be < limit * 1.5
    end
  end
end
