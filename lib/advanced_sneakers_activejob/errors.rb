# frozen_string_literal: true

module AdvancedSneakersActiveJob
  class PublishError < StandardError; end

  # Raised when a delay exceeds LeveledDelayedPublisher::MAX_DELAY.
  class DelayTooLargeError < PublishError; end

  # Raised when config.publisher_confirms is on for a job and the broker did not confirm its
  # message after config.publisher_confirm_attempts publishes.
  #
  # This class does not inherit from ActiveJob::EnqueueError on purpose. Since Rails 7.1,
  # #perform_later rescues EnqueueError and only returns false. Callers seldom check that
  # value, so the lost message would stay silent. This error propagates out of #perform_later.
  #
  # ActiveJob.perform_all_later raises it after the whole batch, when the broker did not confirm
  # some of the jobs. #jobs lists those jobs. The other jobs of the batch are published and
  # confirmed.
  class PublishNotConfirmed < PublishError
    attr_reader :jobs

    def initialize(message = nil, jobs: [])
      super(message)
      @jobs = jobs
    end
  end

  # Raised by LeveledDelayedPublisher#declare_topology! when the broker is too
  # old to support quorum-queue message TTL (RabbitMQ < 3.10).
  class BrokerVersionError < StandardError; end
end
