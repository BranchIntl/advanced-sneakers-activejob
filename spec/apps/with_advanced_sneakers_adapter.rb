# frozen_string_literal: true

require 'bundler/setup'
require 'rails'
require 'active_job/railtie'
require 'action_mailer/railtie' unless ENV['SKIP_MAILER']

$LOAD_PATH.unshift File.expand_path('../../../lib', __dir__)
require 'advanced/sneakers/activejob'

class App < Rails::Application
  config.root = __dir__
  config.active_job.queue_adapter = :advanced_sneakers
  config.active_job.queue_name_prefix = ENV['ACTIVE_JOB_QUEUE_NAME_PREFIX'] if ENV['ACTIVE_JOB_QUEUE_NAME_PREFIX']
  config.active_job.queue_name_delimiter = ENV['ACTIVE_JOB_QUEUE_NAME_DELIMITER'] if ENV['ACTIVE_JOB_QUEUE_NAME_DELIMITER']
  config.eager_load = true
  config.logger = Logger.new(Rails.root.join('log/rails.log'))
  config.logger.level = :debug
  config.action_mailer.delivery_method = :test unless ENV['SKIP_MAILER']
end

App.initialize!

# The broker returns the first publish to a new delay. The publisher then creates the delay queue and
# publishes the message again on another thread. The exit hook waits for that thread only after it
# has started, so a process that exits at once can lose the message. Call this before the process exits.
def wait_for_queues(*names, timeout: 5)
  connection = Bunny.new(ENV.fetch('RABBITMQ_URL'), logger: Logger.new(IO::NULL)).start
  Timeout.timeout(timeout) { sleep 0.01 until names.all? { |name| connection.queue_exists?(name) } }
ensure
  connection&.close
end
