# frozen_string_literal: true

require 'logger'
require 'securerandom'

# A Bunny session that the spec closes through the management API, as a broker restart or a
# network failure would. The session has many consumer channels and the publisher channel, as it
# has when the publisher uses the consumer connection. Bunny reopens the channels one by one, in
# channel id order, after it opens the session. The publisher channel has the highest id, so Bunny
# reopens it last.
#
# The session connects as a user of its own, so that the spec closes exactly this connection.
RSpec.shared_context 'with a connection that the spec closes' do
  let(:user) { "connection-recovery-spec-#{SecureRandom.hex(4)}" }
  let(:password) { SecureRandom.hex(8) }
  let(:exchange_name) { 'connection_recovery_spec' }
  let(:queue_name) { 'connection_recovery_spec' }
  let(:consumer_channels) { 20 }
  let(:forced_closes) { 3 }
  let(:bunny_log) { StringIO.new }
  let(:recoveries) { Queue.new }
  let(:continuation_timeout) { Bunny::Session::DEFAULT_CONTINUATION_TIMEOUT }

  let(:session) do
    url = URI(ENV.fetch('RABBITMQ_URL'))
    url.user = user
    url.password = password

    Bunny.new(
      url.to_s,
      network_recovery_interval: 0.2,
      continuation_timeout: continuation_timeout,
      logger: Logger.new(bunny_log, level: :warn)
    )
  end

  let(:admin_connection) { Bunny.new(ENV.fetch('RABBITMQ_URL'), logger: Logger.new(IO::NULL)).start }
  let(:admin_channel) { admin_connection.create_channel }

  let(:publisher_log) { StringIO.new }

  def wait_until(timeout:, what:, raise_on_timeout: true)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout

    until yield
      if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        raise "Timed out after #{timeout}s waiting for #{what}" if raise_on_timeout

        return
      end

      sleep 0.05
    end
  end

  def drain_queue
    payloads = []

    loop do
      _delivery_info, _properties, payload = admin_channel.basic_get(queue_name, manual_ack: false)
      break if payload.nil?

      payloads << payload
    end

    payloads
  end

  def registered_channels
    session.instance_variable_get(:@channels).size
  end

  def bunny_3_1_or_later?
    Gem::Version.new(Bunny::VERSION) >= Gem::Version.new('3.1')
  end

  # Publishes from a thread while the spec closes the connection several times.
  # Returns the payloads whose publish returned with no error, and the errors.
  def publish_through_forced_closes
    stop = false
    published = Queue.new
    errors = Queue.new

    publishing = Thread.new do
      sequence = 0

      until stop
        payload = "during-#{sequence}"
        begin
          publisher.publish(payload, routing_key: queue_name)
          published << payload
        rescue StandardError => e
          errors << e
        end

        sequence += 1
        sleep 0.001
      end
    end

    wait_until(timeout: 10, what: 'the first publish') { publisher.channel }
    yield if block_given?

    forced_closes.times do |index|
      rabbitmq_close_user_connections(user)

      wait_until(timeout: 20, what: "recovery #{index + 1}") { recoveries.size > index }
      sleep 0.3 # let the thread publish on the recovered channel
    end

    stop = true
    publishing.join(60)

    [Array.new(published.size) { published.pop }, Array.new(errors.size) { errors.pop }]
  end

  before do
    rabbitmq_create_user(user, password: password)
    allow(publisher).to receive(:logger).and_return(Logger.new(publisher_log))

    admin_channel.queue(queue_name, durable: true).bind(admin_channel.direct(exchange_name), routing_key: queue_name)

    session.after_recovery_completed { recoveries << true }
    session.start
    # Named queues: Bunny 3.6 does not recover a consumer of a server-named queue after the
    # second recovery (it consumes from the name of the first recovery, and the broker closes
    # the channel with NOT_FOUND). Kicks workers use named queues.
    consumer_channels.times do |index|
      channel = session.create_channel
      channel.prefetch(1)
      channel.queue("#{queue_name}.consumer.#{index}", exclusive: true).subscribe { |*| nil }
    end
  end

  after do
    session.close if session.open?
    admin_connection.close
    rabbitmq_delete_user(user)
  end
end
