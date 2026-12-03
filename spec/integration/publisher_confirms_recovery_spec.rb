# frozen_string_literal: true

# Publisher confirms while the spec closes the connection. These examples run on Bunny 2.24 and
# on Bunny 3.x, except where an example says otherwise.
describe 'Publisher confirms during a connection recovery', :rabbitmq do
  include_context 'with a connection that the spec closes'

  # A confirm wait that started before a forced close ends only at the continuation timeout.
  # A short timeout keeps the spec fast.
  let(:continuation_timeout) { 2_000 }

  let(:publisher) do
    AdvancedSneakersActiveJob::Publisher.new(
      connection: session,
      exchange: exchange_name,
      exchange_options: { type: :direct },
      publisher_confirms: true
    )
  end

  def wait_for_payloads(expected)
    payloads = []
    wait_until(timeout: 10, what: 'the published messages', raise_on_timeout: false) do
      payloads.concat(drain_queue)
      (expected - payloads).empty?
    end

    payloads
  end

  # Runs the block before the first #wait_for_confirms on the publisher channel, or before each
  # one with every: true.
  def before_confirm_wait(every: false, &block)
    publisher.publish('warm-up', routing_key: queue_name)
    channel = publisher.channel
    calls = 0

    allow(channel).to receive(:wait_for_confirms).and_wrap_original do |original|
      calls += 1
      block.call(channel) if every || calls == 1
      original.call
    end

    channel
  end

  def close_connection_and_wait_for_recovery(channel)
    recoveries_before = recoveries.size
    rabbitmq_close_user_connections(user)
    wait_until(timeout: 20, what: 'the recovery') { recoveries.size > recoveries_before && channel.open? }
  end

  context 'when a thread publishes while the spec closes the connection several times' do
    # Bunny 2.x reopens the consumer channels before the publisher channel, and a publish in that
    # window makes the broker close the connection with CHANNEL_ERROR. With many consumer channels
    # Bunny 2.x then recovers again and again, and the forced closes do not end. Without consumer
    # channels the window is short. That is the case of a separate publish connection.
    let(:consumer_channels) { bunny_3_1_or_later? ? 20 : 0 }

    it 'delivers every message whose publish returned' do
      published, errors = publish_through_forced_closes
      payloads = wait_for_payloads(published)

      aggregate_failures do
        expect(published).not_to be_empty
        expect(published - payloads).to be_empty

        if bunny_3_1_or_later?
          expect(errors).to be_empty
          expect(bunny_log.string).not_to include("expected 'channel.open'")
        else
          # Bunny 2.x publishes on a channel that it has not reopened. The broker then closes the
          # connection again, and a publish can use all its attempts. It must raise, not lose the message.
          expect(errors).to all(be_a(AdvancedSneakersActiveJob::PublishNotConfirmed))
        end
      end
    end
  end

  context 'when the connection recovers before the confirm wait starts' do
    it 'does not trust the confirm and publishes the message again' do
      channel = before_confirm_wait { |publisher_channel| close_connection_and_wait_for_recovery(publisher_channel) }

      publisher.publish('spans-recovery', routing_key: queue_name)
      payloads = wait_for_payloads(['spans-recovery'])

      aggregate_failures do
        expect(publisher_log.string).to include('connection recovered before the confirm').and include('attempt 1 of 3')
        # At-least-once: the broker can have the first publish too.
        expect(payloads.count('spans-recovery')).to be_between(1, 2)
        expect(publisher.channel).to equal(channel)
      end
    end
  end

  context 'when the confirm wait starts while Bunny recovers the channel' do
    before do
      skip 'Bunny 2.x does not mark channels as closed during a recovery' unless bunny_3_1_or_later?
    end

    it 'publishes the message again on the same channel after Bunny reopens it' do
      channels_before = nil
      channel = before_confirm_wait do |publisher_channel|
        channels_before = registered_channels
        rabbitmq_close_user_connections(user)
        wait_until(timeout: 10, what: 'Bunny to mark the channel as closed') { publisher_channel.closed? }
      end

      publisher.publish('spans-recovery', routing_key: queue_name)
      payloads = wait_for_payloads(['spans-recovery'])

      aggregate_failures do
        expect(publisher_log.string).to include('(Bunny::ChannelAlreadyClosed), attempt 1 of 3')
        expect(payloads.count('spans-recovery')).to be_between(1, 2)
        expect(publisher.channel).to equal(channel)
        expect(registered_channels).to eq(channels_before)
      end
    end
  end

  context 'when the connection recovers before every confirm wait' do
    it 'publishes publisher_confirm_attempts times, then raises PublishNotConfirmed' do
      before_confirm_wait(every: true) { |publisher_channel| close_connection_and_wait_for_recovery(publisher_channel) }

      expect { publisher.publish('never-confirmed', routing_key: queue_name) }
        .to raise_error(AdvancedSneakersActiveJob::PublishNotConfirmed, /after 3 attempts \(last failure: connection recovered before the confirm\)/)

      payloads = wait_for_payloads(['never-confirmed'])

      aggregate_failures do
        expect(publisher_log.string.scan(/attempt \d of 3/)).to eq(['attempt 1 of 3', 'attempt 2 of 3', 'attempt 3 of 3'])
        expect(payloads.count('never-confirmed')).to be <= 3
      end
    end
  end
end
