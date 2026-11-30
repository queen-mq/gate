//! Queen's address: looked up once, saved, and checked every minute.
//!
//! Queen's client normally looks its name up again for every new connection.
//! With [`RESOLVE_ONCE`] on, [`connect`] has the name looked up once, and the
//! client keeps the address for as long as Gate runs.
//!
//! The client cannot change an address it keeps, and every stage holds that
//! client. So when Queen moves, following it means starting everything again,
//! which is what a restart does. [`moved`] notices the move, and Gate exits for
//! whatever runs it to start it again.

use std::collections::BTreeSet;
use std::future::Future;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::time::{Duration, Instant};

use queen_mq::{Config, Queen};

/// The setting for [`connect`]: look Queen's name up once. Off unless it is
/// `on`, `true` or `1`, because it is only right where Queen's address rarely
/// changes and where something starts Gate again after it exits.
pub const RESOLVE_ONCE: &str = "GATE_QUEEN_RESOLVE_ONCE";

/// How long Gate keeps trying that lookup before it falls back to looking the
/// name up for every connection. The fallback lasts until a restart, so a short
/// DNS problem is worth waiting out, but it must not hold up startup for long.
pub const RESOLVE_PATIENCE: Duration = Duration::from_secs(5);
const RESOLVE_RETRY: Duration = Duration::from_millis(500);

/// How [`moved`] paces its checks.
#[derive(Clone, Copy)]
struct Pace {
    /// From one check to the next.
    every: Duration,
    /// From a check that finds Queen has moved to the one that confirms it.
    confirm: Duration,
    /// For a lookup.
    lookup: Duration,
    /// For an address to answer.
    answer: Duration,
}

const PACE: Pace = Pace {
    every: Duration::from_secs(60),
    confirm: Duration::from_secs(5),
    lookup: Duration::from_secs(5),
    answer: Duration::from_secs(3),
};

/// The addresses Queen's client keeps, and the name they came from.
#[derive(Debug)]
pub struct Saved {
    /// The `host:port` in `QUEEN_URL`, and so the Host of every request.
    authority: String,
    /// Never empty.
    addrs: BTreeSet<SocketAddr>,
}

/// Whether the value of [`RESOLVE_ONCE`] turns it on.
pub fn is_on(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "on" | "true" | "1"
    )
}

/// Connect to Queen. With `once`, its name is looked up here and the address is
/// saved, instead of being looked up for every new connection. What was saved is
/// returned for [`moved`] to check, and is `None` if nothing was.
///
/// The client starts a connection whenever a request finds none free, and each
/// new one starts with a lookup. In a Kubernetes pod (`ndots:5`) that can be
/// more than a dozen DNS queries, because every search domain is tried first.
/// If DNS is slow when a burst arrives, the lookups pile up, and the connections
/// waiting on them all open together just after it. In a local test with slow
/// DNS (2026-11-30, 21 graphs), a burst sent about 19,000 queries and added over
/// a thousand connections. With a single lookup at startup, it sent none and
/// added at most 65.
///
/// Only for an `http://` name with no path. An `https://` one can be a load
/// balancer whose address changes, an address needs no lookup, and [`save`]
/// would lose a path. If the name cannot be resolved in time, Gate starts anyway
/// and looks it up for every connection.
pub async fn connect(
    url: &str,
    once: bool,
    patience: Duration,
) -> queen_mq::Result<(Queen, Option<Saved>)> {
    if once {
        match named_authority(url) {
            None => tracing::info!(
                "{RESOLVE_ONCE} is on, but QUEEN_URL is not an http:// name without a path, \
                 so it has no effect"
            ),
            Some(authority) => {
                let (to, host) = (url.to_string(), authority.to_string());
                // The lookup blocks, so it does not run on the async runtime. A
                // lookup that hangs is left behind when the patience runs out.
                let lookup = tokio::task::spawn_blocking(move || resolve(&to, &host, patience));
                match tokio::time::timeout(patience, lookup).await {
                    Ok(Ok(Ok((queen, saved)))) => {
                        tracing::info!(
                            queen = authority,
                            address = %list(&saved.addrs),
                            "looked Queen's name up once"
                        );
                        return Ok((queen, Some(saved)));
                    }
                    Ok(Ok(Err(error))) => warn_per_connection(&error.to_string()),
                    Ok(Err(error)) => warn_per_connection(&error.to_string()),
                    Err(_) => warn_per_connection("the lookup took too long"),
                }
            }
        }
    }
    Ok((Queen::connect(Config::new(url))?, None))
}

/// A client with its name already looked up, retrying until `patience` is
/// nearly spent.
fn resolve(url: &str, authority: &str, patience: Duration) -> io::Result<(Queen, Saved)> {
    let started = Instant::now();
    loop {
        let found = host_port(authority)
            .to_socket_addrs()
            .and_then(|addrs| save(url, authority, addrs.collect()));
        if found.is_ok() || started.elapsed() + 2 * RESOLVE_RETRY > patience {
            return found;
        }
        std::thread::sleep(RESOLVE_RETRY);
    }
}

/// A client that keeps `addrs`, the addresses of `authority`.
///
/// How: the client resolves a Host override's address once, when it is built.
/// Giving it the URL's own host and port as the override leaves the request,
/// Host header included, exactly as it was. The one thing it would lose is a
/// path in the URL, which the override replaces.
fn save(url: &str, authority: &str, addrs: BTreeSet<SocketAddr>) -> io::Result<(Queen, Saved)> {
    // The client looks up the URL it is given by itself. While DNS is changing,
    // it could find another address than Gate did, and Gate would then check one
    // the client does not use. So with one address the client is given that
    // address, which leaves it nothing to look up. Several have to go by name,
    // and keep that small risk: the client tries all of a name's addresses in
    // turn, but would spread its requests over several URLs.
    let target = match addrs.first() {
        None => return Err(io::Error::other("the name has no address")),
        Some(only) if addrs.len() == 1 => format!("http://{only}"),
        Some(_) => url.to_string(),
    };
    let queen = Config::new(target)
        .host_header(authority)
        .and_then(Queen::connect)
        .map_err(io::Error::other)?;
    let authority = authority.to_string();
    Ok((queen, Saved { authority, addrs }))
}

fn warn_per_connection(error: &str) {
    tracing::warn!(
        %error,
        "could not look Queen's name up at startup, so it is looked up for every connection"
    );
}

/// The `host:port` of an `http://` URL whose host is a name rather than an
/// address, and which has nothing after it.
fn named_authority(url: &str) -> Option<&str> {
    let authority = url.strip_prefix("http://")?.trim_end_matches('/');
    // A bracket is an IPv6 address, and an `@` is a user that does not belong in
    // a Host header. The rest would start a path, a query or a fragment.
    if authority.is_empty() || authority.contains(['[', '@', '/', '?', '#']) {
        return None;
    }
    host(authority)
        .parse::<std::net::IpAddr>()
        .is_err()
        .then_some(authority)
}

/// The name in a [`named_authority`].
fn host(authority: &str) -> &str {
    authority
        .rsplit_once(':')
        .map_or(authority, |(host, _)| host)
}

/// A [`named_authority`] with a port, HTTP's own if it has none. A lookup needs
/// one.
fn host_port(authority: &str) -> String {
    if authority.contains(':') {
        authority.to_string()
    } else {
        format!("{authority}:80")
    }
}

fn list<'a>(addrs: impl IntoIterator<Item = &'a SocketAddr>) -> String {
    let addrs: Vec<String> = addrs.into_iter().map(ToString::to_string).collect();
    addrs.join(", ")
}

/// Wait until Queen has moved, so that Gate has to restart to follow it, and say
/// where it went.
///
/// Every minute, look the name up again in the background. Only when Queen no
/// longer answers at any saved address, and is ready at a new one, has it moved.
/// Anything else keeps the saved address, because a restart could not help:
///
/// * the lookup fails, or finds only saved addresses
/// * there is a new address, but Queen still answers at a saved one
/// * Queen is not ready at the new address either
///
/// Both checks are made again a few seconds later, with a new lookup, so a brief
/// problem does not restart Gate. With nothing saved this never returns: the
/// client looks the name up for every connection, so it follows Queen by itself.
pub async fn moved(saved: Option<Saved>) -> String {
    let Some(saved) = saved else {
        return std::future::pending().await;
    };
    let name = host_port(&saved.authority);
    let reason = watch(&saved, PACE, || async {
        Ok(tokio::net::lookup_host(&name).await?.collect())
    })
    .await;
    tracing::error!(
        queen = saved.authority,
        "{reason}, so Gate is exiting to start again with the new address"
    );
    reason
}

/// What a check found. The addresses are the new ones.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Found {
    /// The lookup gave saved addresses only.
    NothingNew,
    /// The lookup failed.
    NoLookup(String),
    /// Queen still answers at a saved address.
    StillThere(BTreeSet<SocketAddr>),
    /// Queen answers at no saved address, and is not ready at a new one.
    Nowhere(BTreeSet<SocketAddr>),
    /// Queen answers at no saved address, and is ready at this new one.
    Moved(SocketAddr),
}

impl Found {
    fn report(&self, saved: &Saved) {
        let queen = saved.authority.as_str();
        let kept = list(&saved.addrs);
        match self {
            Found::NothingNew => tracing::info!(
                queen, saved = %kept,
                "Queen's name leads to its saved address again"
            ),
            Found::NoLookup(error) => tracing::warn!(
                queen, saved = %kept, %error,
                "could not check Queen's name, so Gate keeps its saved address"
            ),
            Found::StillThere(new) => tracing::warn!(
                queen, saved = %kept, new = %list(new),
                "Queen's name leads to a new address, but Queen still answers at its saved one, \
                 so Gate keeps that. To use the new one now, restart Gate"
            ),
            Found::Nowhere(new) => tracing::warn!(
                queen, saved = %kept, new = %list(new),
                "Queen's name leads to a new address, but Queen does not answer at its saved one \
                 and is not ready at the new one. Gate keeps checking"
            ),
            Found::Moved(new) => tracing::warn!(
                queen, saved = %kept, %new,
                "Queen no longer answers at its saved address and is ready at a new one. Gate \
                 checks again before it restarts"
            ),
        }
    }
}

/// [`moved`], with the pace and the lookup given rather than fixed, so a test can
/// choose them.
async fn watch<L, F>(saved: &Saved, pace: Pace, look_up: L) -> String
where
    L: Fn() -> F,
    F: Future<Output = io::Result<BTreeSet<SocketAddr>>>,
{
    // Only a change is reported, so a problem that lasts is logged once.
    let mut last = Found::NothingNew;
    loop {
        tokio::time::sleep(pace.every).await;
        let mut found = check(saved, pace, &look_up).await;
        if let Found::Moved(_) = found {
            found.report(saved);
            last = found;
            tokio::time::sleep(pace.confirm).await;
            found = check(saved, pace, &look_up).await;
            if let Found::Moved(new) = found {
                return format!("Queen moved from {} to {new}", list(&saved.addrs));
            }
        }
        if found != last {
            found.report(saved);
            last = found;
        }
    }
}

/// Look the name up and, only if that gives a new address, ask who answers where.
async fn check<L, F>(saved: &Saved, pace: Pace, look_up: &L) -> Found
where
    L: Fn() -> F,
    F: Future<Output = io::Result<BTreeSet<SocketAddr>>>,
{
    let current = match tokio::time::timeout(pace.lookup, look_up()).await {
        Ok(Ok(current)) if current.is_empty() => {
            return Found::NoLookup("the name has no address".into())
        }
        Ok(Ok(current)) => current,
        Ok(Err(error)) => return Found::NoLookup(error.to_string()),
        Err(_) => return Found::NoLookup("the lookup took too long".into()),
    };
    let new: BTreeSet<SocketAddr> = current.difference(&saved.addrs).copied().collect();
    if new.is_empty() {
        return Found::NothingNew;
    }
    for addr in &saved.addrs {
        // A Queen that is not ready is still there. It may only be electing a
        // leader, which a restart would not help with.
        if ask(&saved.authority, *addr, pace.answer).await != Answer::NotQueen {
            return Found::StillThere(new);
        }
    }
    for addr in &new {
        if ask(&saved.authority, *addr, pace.answer).await == Answer::Ready {
            return Found::Moved(*addr);
        }
    }
    Found::Nowhere(new)
}

/// Who answers at an address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    /// A Queen that can serve.
    Ready,
    /// A Queen that cannot serve right now, for example without a leader.
    NotReady,
    /// Something else, or nothing in time.
    NotQueen,
}

/// Ask for Queen's `/health` at `addr`, under the name in `authority`.
///
/// The request is the one Queen's client would send: the same Host, and the same
/// proxy if the environment sets one. It always opens a new connection, because
/// one that is already open can still work when new ones no longer do.
pub async fn ask(authority: &str, addr: SocketAddr, patience: Duration) -> Answer {
    let request = async {
        let response = reqwest::Client::builder()
            .resolve(host(authority), addr)
            // Only this address may answer, not one it points to.
            .redirect(reqwest::redirect::Policy::none())
            .timeout(patience)
            .build()?
            .get(format!("http://{authority}/health"))
            .send()
            .await?;
        let ready = response.status().is_success();
        let body: serde_json::Value = response.json().await?;
        reqwest::Result::Ok((ready, body))
    };
    match request.await {
        // Other services have a `/health` too, but only Queen's names its
        // storage engine. It does in 1.x and 2.x, whether or not it is ready.
        Ok((ready, body)) if body["engine"].is_string() => {
            if ready {
                Answer::Ready
            } else {
                Answer::NotReady
            }
        }
        _ => Answer::NotQueen,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    use axum::http::StatusCode;
    use tokio::net::TcpListener;

    use super::*;

    /// No port, so each test server is reached at its own.
    const NAME: &str = "queen.test";

    const READY: (u16, &str) = (
        200,
        r#"{"status":"healthy","engine":"raft","version":"2.11.0","raft":{}}"#,
    );
    const SETTLING: (u16, &str) = (
        503,
        r#"{"status":"settling","engine":"raft","version":"2.11.0","raft":{}}"#,
    );
    const ANOTHER_SERVICE: (u16, &str) = (200, r#"{"status":"healthy","version":"2.11.0"}"#);

    /// The waits that only a failure reaches are long, so a slow machine cannot
    /// turn an answer into none.
    const FAST: Pace = Pace {
        every: Duration::from_millis(5),
        confirm: Duration::from_millis(5),
        lookup: Duration::from_secs(10),
        answer: Duration::from_secs(10),
    };

    /// How long a test waits for something that should take milliseconds.
    const STUCK: Duration = Duration::from_secs(30);

    fn serve(listener: TcpListener, (status, body): (u16, &'static str)) {
        let status = StatusCode::from_u16(status).expect("a status");
        let health = axum::routing::get(move || async move { (status, body) });
        let router = axum::Router::new().route("/health", health);
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
    }

    async fn server(answer: (u16, &'static str)) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("address");
        serve(listener, answer);
        addr
    }

    /// An address where nothing answers. Test servers get much higher ports, so
    /// they cannot take it, and it always comes first among saved addresses.
    fn closed(port: u16) -> SocketAddr {
        assert!(port < 10, "low enough that no server has it");
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn saved<const N: usize>(addrs: [SocketAddr; N]) -> Saved {
        Saved {
            authority: NAME.into(),
            addrs: addrs.into(),
        }
    }

    #[test]
    fn only_an_explicit_on_asks_for_a_single_lookup() {
        for value in ["on", " ON ", "true", "1"] {
            assert!(is_on(value), "{value:?}");
        }
        for value in ["", "off", "0", "false", "onn"] {
            assert!(!is_on(value), "{value:?}");
        }
    }

    #[test]
    fn only_an_http_name_without_a_path_is_looked_up_once() {
        let name = "queen-mq-v2.queen.svc.cluster.local:6632";
        assert_eq!(named_authority(&format!("http://{name}")), Some(name));
        assert_eq!(named_authority(&format!("http://{name}/")), Some(name));
        assert_eq!(named_authority("http://queen"), Some("queen"));
        for url in [
            "http://10.0.0.7:6632",
            "http://10.0.0.7",
            "http://[::1]:6632",
            "https://queen.example:6632",
            "http://user@queen:6632",
            "http://queen:6632/base",
            "http://queen:6632?a=b",
            "http://queen:6632#a",
            "http://",
            "queen:6632",
        ] {
            assert_eq!(named_authority(url), None, "{url}");
        }
    }

    #[test]
    fn a_lookup_always_has_a_port() {
        assert_eq!(host_port("queen:6632"), "queen:6632");
        assert_eq!(host_port("queen"), "queen:80");
        assert_eq!(host("queen:6632"), "queen");
        assert_eq!(host("queen"), "queen");
    }

    /// Gate must start even if DNS cannot answer. `.invalid` is reserved, so it
    /// never resolves (RFC 2606). Nothing is saved, so there is nothing to
    /// check.
    #[tokio::test]
    async fn a_failed_lookup_does_not_stop_gate_from_starting() {
        let patience = Duration::from_millis(50);
        let connected = connect("http://gate-test.invalid:6632", true, patience).await;
        let (_, saved) = connected.expect("connect");
        assert!(saved.is_none());
    }

    /// A single lookup changes how connections are made, and nothing else: the
    /// request reaches the same server with the same path and the same Host. A
    /// URL with a path of its own keeps it, at the price of the single lookup.
    #[tokio::test]
    async fn a_single_lookup_sends_the_same_request() {
        let seen: Arc<parking_lot::Mutex<Vec<(String, String)>>> = Default::default();
        let recorder = seen.clone();
        let router = axum::Router::new().fallback(move |req: axum::extract::Request| {
            let host = req.headers()[axum::http::header::HOST]
                .to_str()
                .expect("a text Host header")
                .to_string();
            recorder.lock().push((req.uri().path().to_string(), host));
            async { axum::Json(serde_json::json!({})) }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("address").port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        for (path, saves) in [("", true), ("/", true), ("/base", false)] {
            seen.lock().clear();
            for once in [false, true] {
                let url = format!("http://localhost:{port}{path}");
                let (queen, saved) = connect(&url, once, Duration::from_secs(5))
                    .await
                    .expect("connect");
                assert_eq!(saved.is_some(), once && saves, "{url}, {once}");
                let _ = queen.admin().queue("q").await;
            }
            let seen = seen.lock();
            assert_eq!(seen.len(), 2, "one request each way: {seen:?}");
            assert_eq!(seen[0], seen[1]);
            assert_eq!(seen[1].1, format!("localhost:{port}"));
        }
    }

    /// With one address, the client uses exactly the one that was looked up, and
    /// cannot find a different one by looking the name up itself. This name has
    /// no address, so the request only arrives if the client never looks.
    #[tokio::test]
    async fn the_client_keeps_exactly_the_address_that_was_looked_up() {
        let hosts: Arc<parking_lot::Mutex<Vec<String>>> = Default::default();
        let recorder = hosts.clone();
        let router = axum::Router::new().fallback(move |headers: axum::http::HeaderMap| {
            let host = headers[axum::http::header::HOST].to_str();
            recorder.lock().push(host.expect("a text Host").to_string());
            async { axum::Json(serde_json::json!({})) }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("address");
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let authority = format!("gate-test.invalid:{}", addr.port());
        let url = format!("http://{authority}");
        let (queen, saved) = save(&url, &authority, [addr].into()).expect("save");
        let _ = queen.admin().queue("q").await;
        assert_eq!(*hosts.lock(), [authority]);
        assert_eq!(saved.addrs, [addr].into());

        // Nothing can be saved without an address, even if the client could find
        // one: Gate would take any address for a new one.
        let authority = format!("localhost:{}", addr.port());
        let url = format!("http://{authority}");
        assert!(save(&url, &authority, BTreeSet::new()).is_err());
    }

    #[tokio::test]
    async fn only_queen_counts_as_an_answer() {
        let one_x = r#"{"status":"healthy","database":"connected","engine":"segments-rust"}"#;
        for (answer, expected) in [
            (READY, Answer::Ready),
            ((200, one_x), Answer::Ready),
            (SETTLING, Answer::NotReady),
            (ANOTHER_SERVICE, Answer::NotQueen),
            ((200, "ok"), Answer::NotQueen),
            ((404, ""), Answer::NotQueen),
        ] {
            let addr = server(answer).await;
            assert_eq!(ask(NAME, addr, FAST.answer).await, expected, "{answer:?}");
        }

        // A closed port, one that closes every connection, and one that never
        // answers.
        assert_eq!(ask(NAME, closed(1), FAST.answer).await, Answer::NotQueen);
        let closing = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = closing.local_addr().expect("address");
        tokio::spawn(async move { while closing.accept().await.is_ok() {} });
        assert_eq!(ask(NAME, addr, FAST.answer).await, Answer::NotQueen);
        let silent = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = silent.local_addr().expect("address");
        let brief = Duration::from_millis(200);
        assert_eq!(ask(NAME, addr, brief).await, Answer::NotQueen);
    }

    /// The check is only worth something if it is the request Queen's client
    /// would send, and if only the address itself can answer it.
    #[tokio::test]
    async fn the_check_keeps_the_name_and_follows_no_redirect() {
        let queen = server(READY).await;
        let seen: Arc<parking_lot::Mutex<Vec<String>>> = Default::default();
        let recorder = seen.clone();
        let router = axum::Router::new().fallback(move |req: axum::extract::Request| {
            let host = req.headers()[axum::http::header::HOST].to_str();
            let host = host.expect("a text Host").to_string();
            recorder.lock().push(format!("{host}{}", req.uri().path()));
            async move { axum::response::Redirect::temporary(&format!("http://{queen}/health")) }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("address");
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        assert_eq!(ask(NAME, addr, FAST.answer).await, Answer::NotQueen);
        assert_eq!(*seen.lock(), [format!("{NAME}/health")]);
    }

    #[tokio::test]
    async fn gate_moves_only_when_queen_is_gone_and_ready_elsewhere() {
        let ready = server(READY).await;
        let also_ready = server(READY).await;
        let settling = server(SETTLING).await;
        let other = server(ANOTHER_SERVICE).await;
        let (gone, also_gone) = (closed(1), closed(2));

        for (kept, current, expected) in [
            // Nothing new, even if Queen is down or one address has gone.
            (vec![ready], vec![ready], Found::NothingNew),
            (vec![gone], vec![gone], Found::NothingNew),
            (vec![gone, ready], vec![ready], Found::NothingNew),
            // Queen still answers at a saved address, ready or not.
            (
                vec![ready],
                vec![also_ready],
                Found::StillThere([also_ready].into()),
            ),
            (
                vec![settling],
                vec![ready],
                Found::StillThere([ready].into()),
            ),
            (
                vec![gone, ready],
                vec![also_ready],
                Found::StillThere([also_ready].into()),
            ),
            // It does not, and an open port at the new address is not enough.
            (
                vec![gone],
                vec![also_gone],
                Found::Nowhere([also_gone].into()),
            ),
            (
                vec![gone],
                vec![settling],
                Found::Nowhere([settling].into()),
            ),
            (vec![gone], vec![other], Found::Nowhere([other].into())),
            // It has moved, even if another service took its old address, if the
            // old address is still listed, or if only one new one is ready.
            (vec![gone], vec![ready], Found::Moved(ready)),
            (vec![other], vec![ready], Found::Moved(ready)),
            (vec![gone], vec![gone, ready], Found::Moved(ready)),
            (
                vec![gone, also_gone],
                vec![settling, ready],
                Found::Moved(ready),
            ),
        ] {
            let saved = Saved {
                authority: NAME.into(),
                addrs: kept.iter().copied().collect(),
            };
            let look_up = || std::future::ready(Ok(current.iter().copied().collect()));
            let found = check(&saved, FAST, &look_up).await;
            assert_eq!(found, expected, "kept {kept:?}, now {current:?}");
        }
    }

    #[tokio::test]
    async fn a_failed_lookup_keeps_the_saved_address() {
        let saved = saved([closed(1)]);

        let failed = || std::future::ready(Err(io::Error::other("no DNS")));
        let found = check(&saved, FAST, &failed).await;
        assert_eq!(found, Found::NoLookup("no DNS".into()));

        let empty = || std::future::ready(Ok(BTreeSet::new()));
        let found = check(&saved, FAST, &empty).await;
        assert!(matches!(found, Found::NoLookup(_)), "{found:?}");

        let hung = std::future::pending::<io::Result<BTreeSet<SocketAddr>>>;
        let brief = Pace {
            lookup: Duration::from_millis(20),
            ..FAST
        };
        let found = check(&saved, brief, &hung).await;
        assert!(matches!(found, Found::NoLookup(_)), "{found:?}");
    }

    #[tokio::test]
    async fn gate_restarts_once_a_second_check_agrees() {
        let old = closed(1);
        let ready = server(READY).await;
        let lookups = AtomicUsize::new(0);
        let look_up = || {
            lookups.fetch_add(1, Ordering::Relaxed);
            std::future::ready(Ok([ready].into()))
        };

        let saved = saved([old]);
        let reason = tokio::time::timeout(STUCK, watch(&saved, FAST, look_up))
            .await
            .expect("Gate does not restart");

        assert_eq!(lookups.load(Ordering::Relaxed), 2, "one lookup per check");
        assert_eq!(reason, format!("Queen moved from {old} to {ready}"));
    }

    /// Whatever clears the problem by the second check, Gate keeps running.
    #[tokio::test]
    async fn a_brief_problem_does_not_restart_gate() {
        enum Then {
            QueenIsBack,
            TheNameIsBack,
            NoLookup,
        }
        for then in [Then::QueenIsBack, Then::TheNameIsBack, Then::NoLookup] {
            let back = Arc::new(AtomicBool::new(false));
            let is_back = back.clone();
            let health = move || {
                let (status, body) = match is_back.load(Ordering::Relaxed) {
                    true => READY,
                    false => (502, "no Queen here"),
                };
                let status = StatusCode::from_u16(status).expect("a status");
                async move { (status, body) }
            };
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let old = listener.local_addr().expect("address");
            let router = axum::Router::new().route("/health", axum::routing::get(health));
            tokio::spawn(async move {
                let _ = axum::serve(listener, router).await;
            });

            let ready = server(READY).await;
            let lookups = AtomicUsize::new(0);
            let look_up = || {
                let first = lookups.fetch_add(1, Ordering::Relaxed) == 0;
                std::future::ready(match then {
                    _ if first => Ok([ready].into()),
                    Then::QueenIsBack => {
                        back.store(true, Ordering::Relaxed);
                        Ok([ready].into())
                    }
                    Then::TheNameIsBack => Ok([old].into()),
                    Then::NoLookup => Err(io::Error::other("no DNS")),
                })
            };
            let several_checks = tokio::time::timeout(STUCK, async {
                while lookups.load(Ordering::Relaxed) < 6 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            });

            let saved = saved([old]);
            tokio::select! {
                reason = watch(&saved, FAST, look_up) => panic!("restarted: {reason}"),
                checked = several_checks => checked.expect("Gate stopped checking"),
            }
        }
    }

    /// Nothing was saved, so the client already follows Queen by itself.
    #[tokio::test]
    async fn without_a_saved_address_gate_never_restarts() {
        let waited = tokio::time::timeout(Duration::from_millis(50), moved(None)).await;
        assert!(waited.is_err());
    }
}
