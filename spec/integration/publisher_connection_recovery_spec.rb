# frozen_string_literal: true

# Bunny 3.1 and later mark every channel as closed while they recover the connection. A publish
# on the publisher channel in that window raises Bunny::ChannelAlreadyClosed. The publisher must
# wait until Bunny reopens that channel, and not open a new one: Bunny keeps the old channel and
# reopens it on each later recovery.
#
# Bunny 2.x does not mark the channels as closed. The publish goes out on a channel that the broker
# has not reopened, and the broker closes the connection with "CHANNEL_ERROR - expected
# 'channel.open'". This spec does not run on Bunny 2.x.
describe 'Publisher during a connection recovery', :rabbitmq do
  before do
    skip 'Bunny 2.x sends a publish on a channel that it has not reopened' unless bunny_3_1_or_later?
  end

  include_context 'with a connection that the spec closes'

  let(:publisher) do
    AdvancedSneakersActiveJob::Publisher.new(
      connection: session,
      exchange: exchange_name,
      exchange_options: { type: :direct }
    )
  end

  it 'waits for Bunny to reopen the publisher channel and does not open a new one' do
    channels_before = publisher_channel = nil

    _published, errors = publish_through_forced_closes do
      channels_before = registered_channels
      publisher_channel = publisher.channel
    end

    final = Array.new(50) { |index| "final-#{index}" }
    final.each { |payload| publisher.publish(payload, routing_key: queue_name) }

    payloads = []
    wait_until(timeout: 10, what: 'the final messages') do
      payloads.concat(drain_queue)
      (final - payloads).empty?
    end

    aggregate_failures do
      expect(bunny_log.string.scan('Recovering from connection.close').size).to eq(forced_closes)
      expect(bunny_log.string).not_to include("expected 'channel.open'")
      expect(errors).to be_empty
      expect(publisher.channel).to equal(publisher_channel)
      expect(registered_channels).to eq(channels_before)
      expect(payloads.count { |payload| payload.start_with?('during-') }).to be_positive
    end
  end
end
