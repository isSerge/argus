use url::Url;

use crate::{
    config::HttpRetryConfig,
    models::{
        ActionId,
        action::{
            ActionConfig, ActionPolicy, ActionTypeConfig, DiscordConfig, GenericWebhookConfig,
            NatsConfig, SlackConfig, StdoutConfig,
        },
        notification::NotificationMessage,
    },
};

/// A builder for creating `ActionConfig` instances for testing.
pub struct ActionBuilder {
    id: Option<ActionId>,
    name: String,
    config: ActionTypeConfig,
    policy: Option<ActionPolicy>,
}

impl ActionBuilder {
    /// Creates a new `ActionBuilder` with the given name.
    pub fn new(name: &str) -> Self {
        Self {
            id: None,
            name: name.to_string(),
            config: ActionTypeConfig::Webhook(GenericWebhookConfig {
                url: Url::parse("http://localhost").unwrap(),
                message: NotificationMessage::default(),
                method: None,
                headers: None,
                secret: None,
                retry_policy: HttpRetryConfig::default(),
            }),
            policy: None,
        }
    }

    /// Sets the Action to use webhook configuration.
    pub fn webhook_config(mut self, url: &str) -> Self {
        self.config = ActionTypeConfig::Webhook(GenericWebhookConfig {
            url: Url::parse(url).unwrap(),
            message: NotificationMessage::default(),
            method: None,
            headers: None,
            secret: None,
            retry_policy: HttpRetryConfig::default(),
        });
        self
    }

    /// Sets the Action to use Slack configuration.
    pub fn slack_config(mut self, url: &str) -> Self {
        self.config = ActionTypeConfig::Slack(SlackConfig {
            slack_url: Url::parse(url).unwrap(),
            message: NotificationMessage::default(),
            retry_policy: HttpRetryConfig::default(),
        });
        self
    }

    /// Sets the Action to use Discord configuration.
    pub fn discord_config(mut self, url: &str) -> Self {
        self.config = ActionTypeConfig::Discord(DiscordConfig {
            discord_url: Url::parse(url).unwrap(),
            message: NotificationMessage::default(),
            retry_policy: HttpRetryConfig::default(),
        });
        self
    }

    /// Sets the Action to use Stdout configuration.
    pub fn stdout_config(mut self, message: Option<NotificationMessage>) -> Self {
        self.config = ActionTypeConfig::Stdout(StdoutConfig { message });
        self
    }

    /// Sets the Action to use NATS configuration.
    pub fn nats_config(mut self, urls: &str, subject: &str) -> Self {
        self.config = ActionTypeConfig::Nats(NatsConfig {
            urls: urls.to_string(),
            subject: subject.to_string(),
            credentials: None,
        });
        self
    }

    /// Sets the message for the action.
    pub fn message(mut self, message: &str) -> Self {
        let new_message = NotificationMessage {
            title: "Test Notification".to_string(),
            body: message.to_string(),
        };

        match &mut self.config {
            ActionTypeConfig::Webhook(cfg) => cfg.message = new_message,
            ActionTypeConfig::Slack(cfg) => cfg.message = new_message,
            ActionTypeConfig::Discord(cfg) => cfg.message = new_message,
            ActionTypeConfig::Telegram(cfg) => cfg.message = new_message,
            ActionTypeConfig::Stdout(cfg) => cfg.message = Some(new_message),
            _ => {}
        }
        self
    }

    /// Sets the Action policy.
    pub fn policy(mut self, policy: ActionPolicy) -> Self {
        self.policy = Some(policy);
        self
    }

    /// Sets the retry policy for the Action.
    pub fn retry_policy(mut self, retry_policy: HttpRetryConfig) -> Self {
        match &mut self.config {
            ActionTypeConfig::Webhook(cfg) => cfg.retry_policy = retry_policy,
            ActionTypeConfig::Slack(cfg) => cfg.retry_policy = retry_policy,
            ActionTypeConfig::Discord(cfg) => cfg.retry_policy = retry_policy,
            ActionTypeConfig::Telegram(cfg) => cfg.retry_policy = retry_policy,
            _ => {}
        }
        self
    }

    /// Builds the `ActionConfig` with the provided values.
    pub fn build(self) -> ActionConfig {
        ActionConfig { id: self.id, name: self.name, config: self.config, policy: self.policy }
    }
}
