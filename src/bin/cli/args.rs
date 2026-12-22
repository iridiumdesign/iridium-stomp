use clap::Parser;
use iridium_stomp::{ConnError, ConnectOptions, Connection, ProxyOptions};

#[derive(Parser)]
#[command(name = "stomp")]
#[command(version)]
#[command(about = "Interactive STOMP client CLI")]
pub struct Cli {
    /// STOMP broker address: host:port, or a stomp://, stomps:// (TLS), ws://
    /// or wss:// (WebSocket) URL.
    ///
    /// stomps:// and wss:// need a build with the `tls` feature, ws:// and
    /// wss:// one with the `ws` feature. TLS trusts the system's
    /// certificate authorities, or those in the file SSL_CERT_FILE names.
    #[arg(short, long, default_value = "127.0.0.1:61613")]
    pub address: String,

    /// Login username
    #[arg(short, long, default_value = "guest")]
    pub login: String,

    /// Passcode
    #[arg(short, long, default_value = "guest")]
    pub passcode: String,

    /// Virtual host to connect to: the CONNECT frame's `host` header.
    ///
    /// RabbitMQ selects a vhost with it; other brokers may use it to pick a
    /// broker instance or ignore it. When not given, "/" is sent.
    #[arg(long, visible_alias = "vhost", value_name = "VHOST")]
    pub host: Option<String>,

    /// HTTP proxy to reach the broker through, as http://host:port.
    #[arg(long, value_name = "URL")]
    pub proxy: Option<String>,

    /// User name and password for the proxy, if it wants them.
    #[arg(long, value_name = "USER:PASSWORD", requires = "proxy")]
    pub proxy_user: Option<String>,

    /// Heartbeat settings (client-send,client-receive in ms)
    #[arg(long, default_value = "10000,10000")]
    pub heartbeat: String,

    /// Destinations to subscribe to (can be specified multiple times)
    #[arg(short, long)]
    pub subscribe: Vec<String>,

    /// Enable TUI mode with panels and live updates
    #[arg(long)]
    pub tui: bool,

    /// Show session summary on exit
    #[arg(long)]
    pub summary: bool,

    /// Send one message, then exit without starting the interactive client.
    ///
    /// The message is sent with a receipt request, so the exit code reflects
    /// whether the broker accepted it: 0 confirmed, 4 rejected, 3 no answer
    /// within --timeout.
    #[arg(
        long,
        num_args = 2,
        value_names = ["DESTINATION", "BODY"],
        conflicts_with_all = ["tui", "subscribe", "summary"],
    )]
    pub send: Option<Vec<String>>,

    /// Seconds to wait for the broker connection before giving up. With --send
    /// it also bounds the receipt wait. Without this bound an unreachable broker
    /// would hang the client indefinitely; raise it if you expect to wait for a
    /// broker that is still coming up.
    #[arg(long, default_value_t = 5, value_name = "SECONDS")]
    pub timeout: u64,
}

impl Cli {
    /// The connect options every mode starts from: what the command line
    /// says about the CONNECT frame and the proxy. Each mode adds its own timeouts
    /// and notifications.
    pub fn connect_options(&self) -> ConnectOptions {
        let mut options = ConnectOptions::default();
        if let Some(host) = &self.host {
            options = options.host(host);
        }
        if let Some(url) = &self.proxy {
            let mut proxy = ProxyOptions::new(url);
            if let Some(user) = &self.proxy_user {
                let (user, password) = user.split_once(':').unwrap_or((user, ""));
                proxy = proxy.credentials(user, password);
            }
            options = options.proxy(proxy);
        }
        options
    }

    /// The address as it may be shown: without any credentials, which do not
    /// belong in it and are refused, but by then it has been printed; and
    /// without a query, which may hold a token.
    ///
    /// An `@` after the host may belong to a token, or end a passcode with a
    /// `/` or `?` in it. Nothing says which side of it is the secret, so then
    /// only the scheme is shown.
    pub fn display_address(&self) -> String {
        without_secrets(&self.address)
    }

    /// `display_address`, and the proxy if there is one: what to name when a
    /// connection fails, since either may be at fault.
    pub fn display_route(&self) -> String {
        let address = self.display_address();
        match &self.proxy {
            Some(proxy) => format!("{address} through proxy {}", without_secrets(proxy)),
            None => address,
        }
    }

    /// Connect to the broker `--address` names, in whichever form it is given.
    pub async fn connect(&self, options: ConnectOptions) -> Result<Connection, ConnError> {
        let (addr, hb) = (&self.address, &self.heartbeat);
        if addr.contains("://") {
            Connection::connect_url(addr, &self.login, &self.passcode, hb, options).await
        } else {
            Connection::connect_with_options(addr, &self.login, &self.passcode, hb, options).await
        }
    }
}

/// See `Cli::display_address`.
fn without_secrets(address: &str) -> String {
    let (scheme, rest) = match address.split_once("://") {
        Some((scheme, rest)) => (format!("{scheme}://"), rest),
        None => (String::new(), address),
    };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(end);
    if tail.contains('@') {
        return format!("{scheme}[hidden]");
    }
    // The last `@`: a passcode may contain one.
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let path = tail.split(['?', '#']).next().unwrap_or_default();
    format!("{scheme}{host}{path}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_proxy_is_displayed_without_its_credentials() {
        let cli = Cli::parse_from(["stomp", "-a", "b:1", "--proxy", "http://me:secret@p:3128"]);
        assert_eq!(cli.display_route(), "b:1 through proxy http://p:3128");
        assert_eq!(
            Cli::parse_from(["stomp", "-a", "b:1"]).display_route(),
            "b:1"
        );
    }

    #[test]
    fn credentials_in_the_address_are_not_displayed() {
        for (given, shown) in [
            ("broker:61613", "broker:61613"),
            ("stomps://broker:61614", "stomps://broker:61614"),
            ("stomps://alice:secret@broker", "stomps://broker"),
            ("stomps://alice:se@cret@broker", "stomps://broker"),
            ("alice:secret@broker:61613", "broker:61613"),
            ("wss://broker/ws?token=secret", "wss://broker/ws"),
            ("wss://broker/ws#secret", "wss://broker/ws"),
            ("wss://broker/ws?token=user@secret", "wss://[hidden]"),
            ("wss://broker/secret@secret", "wss://[hidden]"),
            ("wss://alice:se?cret@broker/ws", "wss://[hidden]"),
            ("wss://alice:se/cret@broker/ws", "wss://[hidden]"),
            ("alice:se/cret@broker:61613", "[hidden]"),
        ] {
            let cli = Cli::parse_from(["stomp", "-a", given]);
            assert_eq!(cli.display_address(), shown);
        }
    }
}
