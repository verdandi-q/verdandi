use core::net::{IpAddr, Ipv6Addr};
use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

const AWS_METADATA_V6: Ipv6Addr = Ipv6Addr::new(0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x254);

pub const WINDOW_S: u64 = 300;

fn digits(t: u64, buf: &mut [u8; 20]) -> &[u8] {
    let mut rest = t;
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (rest % 10) as u8;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    &buf[i..]
}

fn hex(nibble: u8) -> char {
    char::from(match nibble {
        0..=9 => b'0' + nibble,
        _ => b'a' + nibble - 10,
    })
}

fn nibble(byte: u8) -> u8 {
    if byte <= b'9' {
        byte - b'0'
    } else {
        byte - b'a' + 10
    }
}

pub fn sign(secret: &[u8], t: u64, body: &[u8]) -> String {
    let mut buf = [0u8; 20];
    let ts = digits(t, &mut buf);
    let mut mac = HmacSha256::new_from_slice(secret).expect("an hmac accepts any key length");
    mac.update(ts);
    mac.update(b".");
    mac.update(body);
    let tag = mac.finalize().into_bytes();
    let mut out = String::with_capacity(2 + ts.len() + 4 + 64);
    out.push_str("t=");
    out.push_str(core::str::from_utf8(ts).expect("decimal digits are utf8"));
    out.push_str(",v1=");
    for byte in tag {
        out.push(hex(byte >> 4));
        out.push(hex(byte & 0xf));
    }
    out
}

pub fn verify(secret: &[u8], header: &str, body: &[u8], now: u64) -> bool {
    if secret.is_empty() {
        return false;
    }
    let Some((t_text, mac_text)) = header.split_once(",v1=") else {
        return false;
    };
    let Some(t_text) = t_text.strip_prefix("t=") else {
        return false;
    };
    if t_text.is_empty() || !t_text.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    let Ok(t) = t_text.parse::<u64>() else {
        return false;
    };
    let mut buf = [0u8; 20];
    let ts = digits(t, &mut buf);
    if ts != t_text.as_bytes() {
        return false;
    }
    if t.abs_diff(now) > WINDOW_S {
        return false;
    }
    if mac_text.len() != 64
        || !mac_text
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return false;
    }
    let mut tag = [0u8; 32];
    for (i, pair) in mac_text.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        tag[i] = nibble(pair[0]) << 4 | nibble(pair[1]);
    }
    let mut mac = HmacSha256::new_from_slice(secret).expect("an hmac accepts any key length");
    mac.update(ts);
    mac.update(b".");
    mac.update(body);
    mac.verify_slice(&tag).is_ok()
}

fn normalise(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
        other => other,
    }
}

pub fn refused(ip: IpAddr, own: &[IpAddr]) -> bool {
    let ip = normalise(ip);
    own.iter().any(|o| normalise(*o) == ip)
        || match ip {
            IpAddr::V4(v4) => v4.is_unspecified() || v4.is_link_local(),
            IpAddr::V6(v6) => {
                v6 == AWS_METADATA_V6 || v6.is_unspecified() || v6.segments()[0] & 0xffc0 == 0xfe80
            }
        }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused_ip(ip: &str) -> bool {
        refused(ip.parse().expect("an address"), &[])
    }

    #[test]
    fn link_local_unspecified_and_own_addresses_are_refused_and_unicast_is_not() {
        for (ip, yes) in [
            ("169.254.169.254", true),
            ("169.254.0.1", true),
            ("169.253.255.255", false),
            ("10.0.0.5", false),
            ("172.16.0.1", false),
            ("192.168.1.1", false),
            ("127.0.0.1", false),
            ("0.0.0.0", true),
            ("::", true),
            ("fe80::1", true),
            ("fec0::1", false),
            ("::1", false),
        ] {
            assert_eq!(refused_ip(ip), yes, "{ip}");
        }
    }

    #[test]
    fn an_address_of_the_node_itself_is_refused_and_a_different_one_is_not() {
        let own = [
            "fe80::1".parse().expect("an address"),
            "192.168.1.1".parse().expect("an address"),
        ];
        assert!(refused("fe80::1".parse().expect("an address"), &own));
        assert!(refused("192.168.1.1".parse().expect("an address"), &own));
        assert!(!refused("10.0.0.5".parse().expect("an address"), &own));
    }

    #[test]
    fn an_ipv4_mapped_ipv6_address_is_judged_as_its_ipv4_form() {
        for (ip, yes) in [
            ("::ffff:169.254.169.254", true),
            ("::ffff:169.254.0.1", true),
            ("::ffff:10.0.0.5", false),
            ("::ffff:0.0.0.0", true),
        ] {
            assert_eq!(refused_ip(ip), yes, "{ip}");
        }
    }

    #[test]
    fn the_aws_ipv6_metadata_endpoint_is_refused_and_other_ula_is_not() {
        for (ip, yes) in [
            ("fd00:ec2::254", true),
            ("fd00:ec2::255", false),
            ("fd00:1234::1", false),
            ("fdfe:dcba:1234::1", false),
        ] {
            assert_eq!(refused_ip(ip), yes, "{ip}");
        }
    }

    #[test]
    fn an_own_mapped_ipv6_address_refuses_its_ipv4_form() {
        let own = ["::ffff:10.0.0.5".parse().expect("an address")];
        assert!(refused("10.0.0.5".parse().expect("an address"), &own));
        assert!(refused(
            "::ffff:10.0.0.5".parse().expect("an address"),
            &own
        ));
        assert!(!refused("10.0.0.6".parse().expect("an address"), &own));
    }

    const NOW: u64 = 1_700_000_000;
    const BODY: &[u8] = b"{\"a\":1}";
    const SECRET: &[u8] = b"secret";

    #[test]
    fn a_signature_verifies_at_the_same_time_and_at_both_window_edges() {
        for t in [NOW, NOW - WINDOW_S, NOW + WINDOW_S] {
            let header = sign(SECRET, t, BODY);
            assert!(verify(SECRET, &header, BODY, NOW), "{t}");
        }
    }

    #[test]
    fn a_timestamp_more_than_the_window_away_is_rejected_in_either_direction() {
        for t in [NOW - WINDOW_S - 1, NOW + WINDOW_S + 1] {
            let header = sign(SECRET, t, BODY);
            assert!(!verify(SECRET, &header, BODY, NOW), "{t}");
        }
    }

    #[test]
    fn a_wrong_secret_or_a_changed_body_is_rejected() {
        let header = sign(SECRET, NOW, BODY);
        assert!(!verify(b"other", &header, BODY, NOW));
        assert!(!verify(SECRET, &header, b"{\"a\":2}", NOW));
    }

    #[test]
    fn a_malformed_header_is_rejected() {
        let header = sign(SECRET, NOW, BODY);
        let mac = header.split_once(",v1=").expect("a mac").1;
        for bad in [
            format!("t={NOW}"),
            format!("v1={mac}"),
            format!("t=-1,v1={mac}"),
            format!("t=abc,v1={mac}"),
            format!("t={NOW},v1={mac}g"),
            format!("t={NOW},v1={}", &mac[..63]),
            format!("t={NOW},v1={}", mac.to_uppercase()),
        ] {
            assert!(!verify(SECRET, &bad, BODY, NOW), "{bad}");
        }
    }

    #[test]
    fn a_timestamp_with_a_leading_zero_is_rejected() {
        let header = sign(SECRET, NOW, BODY);
        let padded = format!("t=0{}", &header[2..]);
        assert!(!verify(SECRET, &padded, BODY, NOW), "{padded}");
        assert!(verify(SECRET, &header, BODY, NOW));
    }

    #[test]
    fn a_known_answer_pins_the_exact_header() {
        assert_eq!(
            sign(b"secret", 1_700_000_000, b"{\"a\":1}"),
            "t=1700000000,v1=49f24e537407743fa4a0242bb63b94b9a47ee99cbbe071ccd8a22550ae411686"
        );
    }

    #[test]
    fn an_empty_secret_signs_but_does_not_verify() {
        let header = sign(b"", NOW, BODY);
        assert!(header.starts_with("t=1700000000,v1="));
        assert!(!verify(b"", &header, BODY, NOW));
    }
}
