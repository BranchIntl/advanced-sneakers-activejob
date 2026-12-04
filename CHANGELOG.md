# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## [Unreleased](https://github.com/BranchIntl/advanced-sneakers-activejob/compare/v0.8.0...HEAD)

### Added
- [#23](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/23) Opt-in publisher confirms. `config.publisher_confirms` accepts `true`, `false` or a callable that receives the job. The default is `false`. Jobs that opt in use separate publishers with channels in confirm mode. When a confirm fails, the publisher publishes the message again, up to `config.publisher_confirm_attempts` times (default: 3). Then `perform_later` raises `AdvancedSneakersActiveJob::PublishNotConfirmed`.
- [#23](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/23) A job class can set `self.publisher_confirms` (`true`, `false` or a callable). It overrides `config.publisher_confirms` for that class and its subclasses.
- [#23](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/23) `ActiveJob.perform_all_later` support (`enqueue_all`). Each publisher writes all its messages of the batch and waits one time for the confirms. It publishes again only the messages that the broker did not confirm. Every job gets `successfully_enqueued?` and `enqueue_error`. When the broker did not confirm some jobs after all attempts, `perform_all_later` raises `PublishNotConfirmed`, and `PublishNotConfirmed#jobs` returns these jobs.
- [#23](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/23) The gem no longer depends on `bunny-publisher`. It has a copy of `BunnyPublisher::Base`, `::Mandatory`, `::Callbacks` and the errors of `bunny-publisher` 0.2.0 (MIT licence, kept in `lib/advanced_sneakers_activejob/bunny_publisher/LICENSE.txt`) as `AdvancedSneakersActiveJob::BunnyPublisher`. `bunny-publisher` 0.2.0 is the last release and requires `bunny ~> 2.17`. A subclass of `::BunnyPublisher::Base` in an application must change to `::AdvancedSneakersActiveJob::BunnyPublisher::Base`.
- [#23](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/23) Support for Bunny 3.x. The gem now depends on `bunny >= 2.24, < 4` directly. An application can use Bunny 2.24 or 3.x. With Bunny 3.1.0 or later, a publish during a connection recovery no longer goes out on a channel that the broker has not reopened.

### Changed
- [#19](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/19) Bump minimum Ruby version from 2.5 to 3.3
- [#19](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/19) Bump minimum ActiveJob version from 6.0 to 7.1

### Removed
- [#19](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/19) Drop support for Ruby 2.5, 2.6, 2.7, 3.0, 3.1, and 3.2
- [#19](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/19) Drop support for ActiveJob 6.0, 6.1, and 7.0
- [#17](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/17) Revert [#12](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/12). `LeveledDelayedPublisher#publish` no longer creates the destination binding before a delayed publish, and the `leveled_ensure_binding_on_publish` config key is removed. Worker queues still get the `delay.delivery.x` binding at subscribe time ([#10](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/10)).
- [#15](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/15) `AdvancedSneakersActiveJob::Configuration` no longer has class-level config readers and writers, for example `Configuration.log_level`. Use `AdvancedSneakersActiveJob.config` and `AdvancedSneakersActiveJob.configure`. They work as before.

### Fixed
- With Bunny 3, a connection recovery no longer logs `ChannelAlreadyClosed` errors for the `delay.delivery.x` exchange and for the `delay.delivery.x` binding of each consumer queue. A consumer declares them on a short-lived channel. Bunny 3 records topology on the connection and replays it on the closed channel. The consumer now declares them without recording them. They are durable, so the broker keeps them.
- With Bunny 3, a connection recovery no longer declares again each queue that the publisher created for a returned message, for example a `delayed:<seconds>` queue. Before, a queue that a cleanup job had deleted came back on each recovery, once for each process that had published to it.
- [#26](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/26) A process that exits right after it publishes a job to a new delay or queue no longer loses the job. At exit, the publisher now waits for every message that the broker returned before the exit, and for its publish again, up to `timeout_at_exit` (default: 5 seconds). Before, it waited 50 ms and could miss a returned message that arrived later.
- [#23](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/23) With Bunny 3.1 or later, a publisher waits for Bunny to reopen its channel when a publish fails with `Bunny::ChannelAlreadyClosed` during a connection recovery. Before, it opened a new channel, and the old channel stayed on the connection: each recovery during a publish added one channel. A channel that the broker closed is replaced at once, as before.
- [#17](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/17) The `delay.delivery.x` bind in the mandatory republish flow runs on its own short-lived channel. A broker refusal of that bind no longer closes the shared publish channel and blocks every later publish in the process; it logs one error.
- [#22](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/22) The `delay.delivery.x` bind in the mandatory republish flow runs on its own short-lived connection. A broker refusal of that bind no longer closes the shared connection when another thread opens a channel on it at the same moment. Before, consumers on that connection got no messages until it recovered.
- [#18](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/18) `Handler` retries a message that came through `delay.delivery.x` with its destination routing key. Each leveled retry no longer makes the routing key longer until the publish fails, and a legacy retry is no longer dropped.
- [#18](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/18) `Handler` keeps the retry count in the `x-death-count` header. RabbitMQ 4.x ignores the `x-death` header that a client publishes, so retries on 4.x stayed at the first delay.
- [#15](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/15) The gem no longer uses `ActiveSupport::Configurable`. Rails 8.1 no longer prints its deprecation warning when the gem loads. Rails 8.2 removes `ActiveSupport::Configurable`.


## [0.8.0](https://github.com/BranchIntl/advanced-sneakers-activejob/compare/v0.7.0...v0.8.0) - 2026-07-20

### Added
- [#10](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/10) Auto-bind every ActiveJob worker queue to `delay.delivery.x` (routing key `#.<queue>`) at subscribe time. Unconditional and idempotent.
- [#11](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/11) `declare_topology!` additionally declares the `delay.delivery.unrouted.x` fanout and the `delay.delivery.parking` quorum queue as a safety net for unroutable matured messages. README documents the alternate-exchange policy and the redrive runbook.

### Fixed
- [#11](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/11) `declare_topology!` raises `AdvancedSneakersActiveJob::BrokerVersionError` on brokers older than RabbitMQ 3.10 instead of a cryptic `PRECONDITION_FAILED`.
- [#13](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/13) `Handler#error` selects its publisher through the adapter, so `:leveled` and callable `delayed_delivery` configs apply to consumer-side retries. `:legacy` behavior is unchanged.
- [#13](https://github.com/BranchIntl/advanced-sneakers-activejob/pull/13) Queues auto-created by the mandatory republish flow are bound to both the ActiveJob exchange and `delay.delivery.x`.

## [0.6.0](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.5.0...v0.6.0) - 2022-02-15

### Added
- [#24](https://github.com/veeqo/advanced-sneakers-activejob/pull/24) Test with ruby 3 and ActiveJob v6.1
- [#26](https://github.com/veeqo/advanced-sneakers-activejob/pull/26) Make log level to be configurable
- [#30](https://github.com/veeqo/advanced-sneakers-activejob/pull/30) Add support for ActiveJob v7.0

### Changed
- [#22](https://github.com/veeqo/advanced-sneakers-activejob/pull/22) Migrate from Travis to Github Actions

### Removed
- [#27](https://github.com/veeqo/advanced-sneakers-activejob/pull/27) Drop support of rubies older than 2.5


## [0.5.0](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.4.0...v0.5.0) - 2020-11-30

### Changed
- [#16](https://github.com/veeqo/advanced-sneakers-activejob/pull/16) Switch to bunny-publisher v0.2 (drops republish connection)


## [0.4.0](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.3.6...v0.4.0) - 2020-11-17

### Added
- [#15](https://github.com/veeqo/advanced-sneakers-activejob/pull/15) Add ability to set AMQP message options per job


## [0.3.6](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.3.5...v0.3.6) - 2020-09-18

### Changed
- [#12](https://github.com/veeqo/advanced-sneakers-activejob/pull/12) Refactor changelog to comply with Keep a Changelog
- [#13](https://github.com/veeqo/advanced-sneakers-activejob/pull/13) Use appraisals for Travis matrix

### Fixed
- [#14](https://github.com/veeqo/advanced-sneakers-activejob/pull/14) Fix deprecation warnings of ruby 2.7


## [0.3.5](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.3.4...v0.3.5) - 2020-06-27

### Fixed
- [#11](https://github.com/veeqo/advanced-sneakers-activejob/pull/11) `NoMethodError` on `Rails.application.eager_load!` in Rails initializer


## [0.3.4](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.3.3...v0.3.4) - 2020-06-11

### Added
- [#10](https://github.com/veeqo/advanced-sneakers-activejob/pull/10) Ability to run ActiveJob consumers by wildcards for queue names


## [0.3.3](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.3.2...v0.3.3) - 2020-06-09

### Added
- [#9](https://github.com/veeqo/advanced-sneakers-activejob/pull/9) Ability to run ActiveJob consumers by queue names


## [0.3.2](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.3.1...v0.3.2) - 2020-06-05

### Added
- [#8](https://github.com/veeqo/advanced-sneakers-activejob/pull/8) Ability to run specified ActiveJob queues consumers


## [0.3.1](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.3.0...v0.3.1) - 2020-06-02

### Fixed
- [#6](https://github.com/veeqo/advanced-sneakers-activejob/pull/6) Restore Sneakers::Worker::Classes methods


## [0.3.0](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.2.3...v0.3.0) - 2020-05-21

### Changed
- [#5](https://github.com/veeqo/advanced-sneakers-activejob/pull/5) Publisher is extracted to [bunny-publisher](https://github.com/veeqo/bunny-publisher)


## [0.2.3](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.2.2...v0.2.3) - 2020-04-06

### Added
- [#4](https://github.com/veeqo/advanced-sneakers-activejob/pull/4) Support for custom adapter per job

### Changed
- [#3](https://github.com/veeqo/advanced-sneakers-activejob/pull/3) Refactored support for ActiveJob prefix


## [0.2.2](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.2.1...v0.2.2) - 2020-04-05

### Fixed
-  Cleanup of `puts` and logger mistakenly introduced in version `0.2.1`

## [0.2.1](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.2.0...v0.2.1) - 2020-04-05

### Added
-  [#2](https://github.com/veeqo/advanced-sneakers-activejob/pull/2) Support queue name prefixes


## [0.2.0](https://github.com/veeqo/advanced-sneakers-activejob/compare/v0.1.0...v0.2.0) - 2020-03-23

### Added
- [#1](https://github.com/veeqo/advanced-sneakers-activejob/pull/1) Customizable options for message publishing (`routing_key`, `headers`, etc)


## [0.1.0](https://github.com/veeqo/advanced-sneakers-activejob/releases/tag/v0.1.0) - 2020-03-19

### Added
- `:advanced_sneakers` adapter for ActiveJob
