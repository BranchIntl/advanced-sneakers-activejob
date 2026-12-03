# frozen_string_literal: true

# PublisherConfirms#publish_batch on a real broker. These examples run on Bunny 2.24 and on Bunny 3.x.
describe 'Publisher confirms for a batch', :rabbitmq do
  include_context 'with a connection that the spec closes'

  let(:consumer_channels) { 0 }
  # A confirm wait that started before a forced close ends only at the continuation timeout.
  let(:continuation_timeout) { 2_000 }
  let(:publisher_confirms) { true }

  let(:publisher) do
    AdvancedSneakersActiveJob::Publisher.new(
      connection: session,
      exchange: exchange_name,
      exchange_options: { type: :direct },
      publisher_confirms: publisher_confirms
    )
  end

  let(:payloads) { Array.new(20) { |index| "batch-#{index}" } }

  def publish_batch(batch = payloads)
    publisher.publish_batch(batch.map { |payload| [payload, { routing_key: queue_name }] })
  end

  # Counts the waits on the publisher channel. Runs the block before the first wait.
  def count_confirm_waits(&before_first_wait)
    publisher.publish('warm-up', routing_key: queue_name)
    drain_queue
    channel = publisher.channel
    waits = []

    allow(channel).to receive(:wait_for_confirms).and_wrap_original do |original|
      before_first_wait&.call(channel) if waits.empty?
      waits << channel.unconfirmed_set.size
      original.call
    end

    waits
  end

  it 'publishes every message, then waits for the confirms once' do
    waits = count_confirm_waits

    expect(publish_batch).to eq(Array.new(payloads.size))
    expect(waits).to eq([payloads.size])
    wait_until(timeout: 5, what: 'the messages') { admin_channel.queue(queue_name, durable: true).message_count == payloads.size }
    expect(drain_queue).to eq(payloads)
  end

  context 'when the broker nacks some messages' do
    let(:queue_name) { 'publisher_confirms_batch_spec.full' }

    before do
      # A full queue with overflow reject-publish makes the broker nack each new message.
      # A new channel: the admin channel keeps the queue object of the shared context.
      admin_channel.queue_delete(queue_name)
      channel = admin_connection.create_channel
      channel.queue(queue_name, durable: true, arguments: { 'x-max-length' => 2, 'x-overflow' => 'reject-publish' })
             .bind(channel.direct(exchange_name), routing_key: queue_name)
      channel.close
    end

    it 'publishes again only the nacked messages, and returns PublishNotConfirmed for them' do
      waits = count_confirm_waits
      results = publish_batch(%w[first second third fourth])

      expect(results.first(2)).to eq([nil, nil])
      expect(results.last(2)).to all(be_a(AdvancedSneakersActiveJob::PublishNotConfirmed))
      expect(results.last.message).to include('after 3 attempts (last failure: basic.nack)')
      # One wait for each attempt: the 4 messages, then the 2 nacked ones, two times.
      expect(waits).to eq([4, 2, 2])
      expect(publisher_log.string).to include('did not confirm 2 of 4 messages (basic.nack: 2), attempt 1 of 3')
      expect(drain_queue).to eq(%w[first second])
    end
  end

  context 'when the connection recovers before the confirm' do
    it 'publishes the whole batch again, and every message arrives' do
      waits = count_confirm_waits do |channel|
        recoveries_before = recoveries.size
        rabbitmq_close_user_connections(user)
        wait_until(timeout: 20, what: 'the recovery') { recoveries.size > recoveries_before && channel.open? }
      end

      expect(publish_batch).to eq(Array.new(payloads.size))
      expect(waits.size).to eq(2)
      expect(publisher_log.string).to include('attempt 1 of 3')

      received = []
      wait_until(timeout: 10, what: 'the messages', raise_on_timeout: false) do
        received.concat(drain_queue)
        (payloads - received).empty?
      end
      expect(received).to include(*payloads)
    end
  end

  context 'with publisher confirms off' do
    let(:publisher_confirms) { false }

    it 'publishes every message with no wait' do
      publisher.publish('warm-up', routing_key: queue_name)
      allow(publisher.channel).to receive(:wait_for_confirms)

      expect(publish_batch).to eq(Array.new(payloads.size))
      expect(publisher.channel).not_to have_received(:wait_for_confirms)
      wait_until(timeout: 5, what: 'the messages') { admin_channel.queue(queue_name, durable: true).message_count == payloads.size + 1 }
    end
  end

  context 'when another thread publishes during the batch' do
    it 'waits for the lock, and its message is confirmed with the next wait' do
      waits = count_confirm_waits
      other = nil

      allow(publisher.channel).to receive(:next_publish_seq_no).and_wrap_original do |original|
        other ||= Thread.new { publisher.publish('other thread', routing_key: queue_name) }
        original.call
      end

      expect(publish_batch).to eq(Array.new(payloads.size))
      other.join(10)
      expect(waits).to eq([payloads.size, 1])
      wait_until(timeout: 5, what: 'the messages') { admin_channel.queue(queue_name, durable: true).message_count == payloads.size + 1 }
      expect(drain_queue).to eq(payloads + ['other thread'])
    end
  end
end
