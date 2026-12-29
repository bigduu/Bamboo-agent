use super::*;

#[test]
fn network_scope_is_not_derived_from_hostname_or_userinfo() {
    let good = "bamboo://join/192.168.13.1:44112";
    assert_eq!(target(good).unwrap(), Ipv4Addr::new(192, 168, 13, 1));
    for invalid in [
        "https://join/10.0.0.1:44112",
        "bamboo://join/127.0.0.1:44112",
        "bamboo://join/10.0.0.1:0",
        "bamboo://join/10.0.0.1:443",
        "bamboo://join/0.0.0.0:44112",
        "bamboo://join/169.254.1.1:44112",
        "bamboo://join/203.0.113.1:44112",
        "bamboo://join/[::1]:44112",
        "bamboo://join/mini.local:44112",
        "bamboo://join/10.0.0.1:44112@192.168.0.1:44112",
        "bamboo://join/192.168.0.1:44112?raw",
        "bamboo://join/192.168.0.1:44112#badpin",
    ] {
        assert!(target(invalid).is_err(), "{invalid}");
    }
}

#[tokio::test]
async fn discovery_needs_an_out_of_band_fingerprint_and_never_weakens_a_full_pin() {
    let address = "bamboo://join/10.1.2.3:44444";
    let pinned = format!("{address}#{}", "a".repeat(64));
    for (link, pin) in [
        (address, None),
        (address, Some("")),
        (address, Some("123456")),
        (address, Some("not-a-hex-string")),
        (pinned.as_str(), Some("aaaaaaaaaaaaaaab")),
    ] {
        let err = connect(link, pin).await.err().unwrap();
        assert_eq!(err, BAD_PIN);
    }
    assert!(listen(Ipv4Addr::UNSPECIFIED, true).await.is_err());
    assert!(listen(Ipv4Addr::LOCALHOST, false).await.is_err());
}

// Loopback exercises the actual framing and TLS handshake without relying on
// multicast or opening a listener to other machines during ordinary CI.
fn loopback(offer: &Invitation) -> SocketAddrV4 {
    SocketAddrV4::new(
        Ipv4Addr::LOCALHOST,
        offer.listener.local_addr().unwrap().port(),
    )
}

#[tokio::test]
async fn direct_and_discovered_peers_confirm_the_same_channel_and_exchange_json() {
    for manual in [false, true] {
        let offer = bind(Ipv4Addr::LOCALHOST).unwrap();
        let full = offer.link.split_once('#').unwrap().1;
        let short = offer.fingerprint.to_uppercase();
        assert_eq!(full.len(), 64);
        assert_eq!(short.len(), 16);
        let pin = if manual {
            expected_pin(None, Some(&short))
        } else {
            expected_pin(Some(full), None)
        }
        .unwrap();
        let (mut host, mut guest) =
            tokio::try_join!(offer.accept(), dial(loopback(&offer), pin)).unwrap();
        assert_eq!(host.code(), guest.code());
        assert_eq!(host.code().len(), 6);
        assert!(host.code().bytes().all(|b| b.is_ascii_digit()));
        guest.send(&"worker").await.unwrap();
        assert_eq!(host.receive::<String>().await.unwrap(), "worker");
        host.send(&serde_json::json!({"approved":true}))
            .await
            .unwrap();
        assert_eq!(
            guest.receive::<serde_json::Value>().await.unwrap()["approved"],
            true
        );
        assert!(host.send(&"x".repeat(FRAME_LIMIT)).await.is_err());
        host.stream.write_u16(u16::MAX).await.unwrap();
        host.stream.flush().await.unwrap();
        assert!(guest.receive::<String>().await.is_err());
    }
}

#[tokio::test]
async fn stale_fingerprint_and_changed_certificate_reject_before_any_approval() {
    let old = bind(Ipv4Addr::LOCALHOST).unwrap();
    let new = bind(Ipv4Addr::LOCALHOST).unwrap();
    let pin = old.link.split_once('#').unwrap().1;
    for stale in [pin, old.fingerprint.as_str()] {
        let (host, guest) = tokio::join!(new.accept(), dial(loopback(&new), stale));
        assert!(host.is_err());
        assert_eq!(guest.err().unwrap(), BAD_PIN);
    }
    let address = loopback(&old);
    drop(old);
    assert!(TcpStream::connect(address).await.is_err());
}
