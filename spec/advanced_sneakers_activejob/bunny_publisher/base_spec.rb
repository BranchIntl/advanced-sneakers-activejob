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
end
