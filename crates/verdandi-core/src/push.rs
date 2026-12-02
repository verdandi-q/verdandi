use core::net::{IpAddr, Ipv6Addr};

const AWS_METADATA_V6: Ipv6Addr = Ipv6Addr::new(0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x254);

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
}
