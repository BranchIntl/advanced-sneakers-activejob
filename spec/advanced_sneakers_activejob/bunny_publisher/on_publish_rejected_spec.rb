# frozen_string_literal: true

require 'timeout'

# The fake channels give the reason in the two ways that Bunny does, so both run on every Bunny version.
# spec/integration/on_publish_rejected_spec.rb covers the installed Bunny with a real broker.
describe AdvancedSneakersActiveJob::BunnyPublisher::Base, 'config.on_publish_rejected' do
  let(:calls) { Queue.new }
  let(:callable) { ->(**rejection) { calls << rejection } }
  let(:connection) do
    instance_double(
      Bunny::Session,
      status: :open, closed?: false, transport: instance_double(Bunny::Transport, open?: true),
      automatically_recover?: true, should_retry_recovery?: true, find_channel: nil, heartbeat: 5, heartbeat_timeout: 5
    ).tap { |session| session.instance_variable_set(:@status_mutex, Mutex.new) }
  end
  let(:on_error_callbacks) { [] }
  let(:exchanges) { Array.new(3) { instance_double(Bunny::Exchange, publish: nil) } }
  let(:publisher) { described_class.new(connection: connection, exchange: 'activejob') }

  let(:large_message) { job_message('LargeJob', 'mailers', 'é' * 1_000) }
  let(:small_message) { job_message('SmallJob', 'default', 'a') }
  let(:size_reason) { "PRECONDITION_FAILED - message size #{large_message.bytesize} is larger than configured max size 1000" }

  around do |example|
    config = AdvancedSneakersActiveJob.config
    previous = config.on_publish_rejected
    config.on_publish_rejected = callable
    example.run
  ensure
    config.on_publish_rejected = previous
  end

  before do
    channels = exchanges.map { |exchange| instance_double(Bunny::Channel, id: 1, exchange: exchange) }
    channels.each { |channel| allow(channel).to receive(:on_error) { |&callback| on_error_callbacks << callback } }
    allow(connection).to receive(:create_channel).and_return(*channels)
  end

  def job_message(job_class, queue_name, argument)
    ActiveSupport::JSON.encode(
      'job_class' => job_class, 'job_id' => SecureRandom.uuid, 'provider_job_id' => nil,
      'queue_name' => queue_name, 'priority' => nil, 'arguments' => [argument]
    )
  end

  # The exchange accepts this number of publishes, then fails as Bunny does on a closed channel.
  def close_channel(exchange, after:, reason: nil)
    message = 'cannot use a closed channel! Channel id: 1'
    message += ", closed due to a server-reported channel error: #{reason}" if reason
    accepted = 0

    allow(exchange).to receive(:publish) do
      raise Bunny::ChannelAlreadyClosed.new(message, nil) if accepted >= after

      accepted += 1
    end
  end

  def call_on_error(index, reason)
    on_error_callbacks.fetch(index).call(nil, AMQ::Protocol::Channel::Close.new(406, reason, 60, 40))
  end

  def next_call
    Timeout.timeout(5) { calls.pop }
  end

  def expect_no_more_calls
    sleep 0.05
    expect(calls).to be_empty
  end

  context 'when Bunny puts the size rejection in ChannelAlreadyClosed (2.24)' do
    it 'names the rejected job, not the one published after it, and publishes the next message' do
      close_channel(exchanges[0], after: 2, reason: size_reason)

      [large_message, small_message, 'next'].each { |message| publisher.publish(message) }

      expect(next_call).to eq(reason: size_reason, reply_code: 406, job_class: 'LargeJob', queue_name: 'mailers')
      expect_no_more_calls
      expect(exchanges[1]).to have_received(:publish).once.with('next', anything)
    end
  end

  context 'when Bunny passes the size rejection to on_error (3.6)' do
    it 'names the rejected job one time, and publishes the next message' do
      close_channel(exchanges[0], after: 1)

      publisher.publish(large_message)
      call_on_error(0, size_reason)
      publisher.publish('next')

      expect(next_call).to eq(reason: size_reason, reply_code: 406, job_class: 'LargeJob', queue_name: 'mailers')
      expect_no_more_calls
      expect(exchanges[1]).to have_received(:publish).once.with('next', anything)
    end

    it 'also reports a rejection on the channel that replaced a closed one' do
      close_channel(exchanges[0], after: 0)

      publisher.publish(large_message)
      call_on_error(1, size_reason)

      expect(next_call).to include(job_class: 'LargeJob')
    end

    it 'does not name a job of a newer channel when on_error runs late' do
      close_channel(exchanges[0], after: 1)
      same_size_message = large_message.sub('LargeJob', 'OtherJob')

      publisher.publish(large_message)
      publisher.publish(same_size_message)
      call_on_error(0, size_reason)

      expect(next_call).to include(job_class: 'LargeJob')
    end
  end

  context 'when more publishes follow the rejected one than the publisher remembers' do
    let(:limit) { described_class::RECENT_PUBLISHES_LIMIT }

    it 'names the rejected job when the later messages are smaller' do
      publisher.publish(large_message)
      (limit * 2).times { publisher.publish(small_message) }
      call_on_error(0, size_reason)

      expect(next_call).to include(job_class: 'LargeJob', queue_name: 'mailers')
      expect(publisher.instance_variable_get(:@recent_publishes).size).to eq(limit)
    end

    it 'names the first job when the later messages have the same size' do
      publisher.publish(large_message)
      (limit * 2).times { publisher.publish(large_message.sub('LargeJob', 'OtherJob')) }
      call_on_error(0, size_reason)

      expect(next_call).to include(job_class: 'LargeJob')
    end
  end

  it 'leaves job_class and queue_name nil when the reason is not the message size' do
    reason = "NOT_FOUND - no exchange 'activejob' in vhost '/'"
    close_channel(exchanges[0], after: 1, reason: reason)

    publisher.publish(small_message)
    publisher.publish('next')

    expect(next_call).to eq(reason: reason, reply_code: 404, job_class: nil, queue_name: nil)
  end

  it 'leaves job_class and queue_name nil when no recent publish has the size' do
    publisher.publish(small_message)
    call_on_error(0, size_reason)

    expect(next_call).to eq(reason: size_reason, reply_code: 406, job_class: nil, queue_name: nil)
  end

  it 'reports a closed channel one time when the publisher cannot open a new one at first' do
    close_channel(exchanges[0], after: 1, reason: size_reason)
    publisher.publish(large_message)

    working_channel = instance_double(Bunny::Channel, exchange: exchanges[1], on_error: nil)
    attempts = 0
    allow(connection).to receive(:create_channel) do
      attempts += 1
      raise Bunny::ConnectionClosedError, 'no connection' if attempts == 1

      working_channel
    end

    expect { publisher.publish('next') }.to raise_error(Bunny::ConnectionClosedError)
    publisher.publish('next')

    expect(next_call).to include(job_class: 'LargeJob')
    expect_no_more_calls
  end

  it 'does not call it when the channel closed without a reason from the broker' do
    close_channel(exchanges[0], after: 1)

    publisher.publish(small_message)
    publisher.publish('next')

    expect_no_more_calls
  end

  context 'when the callable publishes through the same publisher' do
    let(:callable) do
      lambda do |**rejection|
        publisher.publish('from the callable')
        calls << rejection
      end
    end

    it 'does not hold the publish lock while the callable runs' do
      close_channel(exchanges[0], after: 1, reason: size_reason)

      publisher.publish(large_message)
      lock = publisher.instance_variable_get(:@mutex)
      lock.synchronize do
        publisher.publish('next')
        expect(calls).to be_empty
      end

      expect(next_call).to include(job_class: 'LargeJob')
      expect(exchanges[1]).to have_received(:publish).with('from the callable', anything)
    end
  end

  context 'when the callable does not return' do
    let(:release) { Queue.new }
    let(:callable) { ->(**) { release.pop } }

    it 'does not block the publish' do
      close_channel(exchanges[0], after: 1, reason: size_reason)

      publisher.publish(large_message)
      Timeout.timeout(5) { publisher.publish('next') }

      expect(exchanges[1]).to have_received(:publish).once.with('next', anything)
    ensure
      release << true
    end
  end

  context 'when the callable raises an error' do
    let(:callable) do
      lambda do |**rejection|
        calls << rejection
        raise 'tracker is down'
      end
    end

    it 'logs the error and publishes the next message' do
      close_channel(exchanges[0], after: 1, reason: size_reason)
      errors = Queue.new
      logger = instance_double(Logger)
      allow(logger).to receive(:error) { |&text| errors << text.call }
      allow(connection).to receive(:logger).and_return(logger)

      publisher.publish(large_message)
      publisher.publish('next')

      expect(Timeout.timeout(5) { errors.pop }).to include('on_publish_rejected raised RuntimeError: tracker is down')
      expect(exchanges[1]).to have_received(:publish).once.with('next', anything)
    end
  end

  context 'when the process cannot start a thread' do
    it 'logs the reason and publishes the next message' do
      close_channel(exchanges[0], after: 1, reason: size_reason)
      log = StringIO.new
      allow(connection).to receive(:logger).and_return(Logger.new(log))
      publisher.publish(large_message)

      allow(Thread).to receive(:new).and_raise(ThreadError, "can't create Thread: Resource temporarily unavailable")
      publisher.publish('next')

      expect(log.string).to include('ERROR', 'was not called', size_reason, "can't create Thread")
      expect(exchanges[1]).to have_received(:publish).once.with('next', anything)
    end
  end

  context 'when it is nil' do
    let(:callable) { nil }

    it 'publishes the next message and remembers no messages' do
      close_channel(exchanges[0], after: 1, reason: size_reason)

      publisher.publish(large_message)
      publisher.publish('next')

      expect(exchanges[1]).to have_received(:publish).once.with('next', anything)
      expect(publisher.instance_variable_get(:@recent_publishes)).to be_empty
    end
  end
end
