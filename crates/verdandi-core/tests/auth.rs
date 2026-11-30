use verdandi_core::auth::{self, Grant, Pattern, Permission, Principal, Role, TokenRecord, User};

struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 11
    }

    fn name(&mut self, stem: &str) -> String {
        format!("{stem}.{}", self.next())
    }
}

fn grant(permission: Permission, pattern: Pattern) -> Grant {
    Grant {
        permission,
        pattern,
    }
}

fn record(id: &str, user: &str, grants: Vec<Grant>, secret: &[u8; 24]) -> TokenRecord {
    TokenRecord {
        id: id.to_owned(),
        secret_hash: auth::hash_secret(secret),
        user: user.to_owned(),
        grants,
    }
}

#[test]
fn hkdf_sha256_matches_the_rfc_5869_zero_salt_vector() {
    let ikm = [0x0bu8; 22];
    let mut okm = [0u8; 42];
    auth::hkdf_sha256(&ikm, &[], &mut okm);
    assert_eq!(
        okm,
        [
            0x8d, 0xa4, 0xe7, 0x75, 0xa5, 0x63, 0xc1, 0x8f, 0x71, 0x5f, 0x80, 0x2a, 0x06, 0x3c,
            0x5a, 0x31, 0xb8, 0xa1, 0x1f, 0x5c, 0x5e, 0xe1, 0x87, 0x9e, 0xc3, 0x45, 0x4e, 0x5f,
            0x3c, 0x73, 0x8d, 0x2d, 0x9d, 0x20, 0x13, 0x95, 0xfa, 0xa4, 0xb6, 0x1a, 0x96, 0xc8,
        ]
    );
}

#[test]
fn base32_matches_the_rfc_4648_lowercase_vectors() {
    for (bytes, text) in [
        (&b"foo"[..], "mzxw6"),
        (&b"foob"[..], "mzxw6yq"),
        (&b"fooba"[..], "mzxw6ytb"),
        (&b"foobar"[..], "mzxw6ytboi"),
    ] {
        assert_eq!(auth::base32_encode(bytes), text);
        assert_eq!(auth::base32_decode(text).as_deref(), Some(bytes));
    }
}

#[test]
fn base32_decode_rejects_uppercase_and_uncanonical_trailing_bits() {
    assert!(auth::base32_decode("MZXW6").is_none());
    assert!(auth::base32_decode("mzxw7").is_none());
    assert_eq!(auth::base32_decode("mzxw6"), Some(b"foo".to_vec()));
}

#[test]
fn base64url_matches_the_rfc_4648_vectors() {
    assert_eq!(auth::base64url_encode(b""), "");
    assert_eq!(auth::base64url_encode(b"f"), "Zg");
    assert_eq!(auth::base64url_encode(b"fo"), "Zm8");
    assert_eq!(auth::base64url_encode(b"foo"), "Zm9v");
    assert_eq!(auth::base64url_encode(&[0u8; 32]), "A".repeat(43));
    assert_eq!(
        auth::base64url_encode(&[0xffu8; 32]),
        format!("{}8", "_".repeat(42))
    );
}

#[test]
fn format_then_parse_round_trips() {
    let mut rng = Lcg(7);
    for _ in 0..64 {
        let mut secret = [0u8; 24];
        for byte in &mut secret {
            *byte = rng.next() as u8;
        }
        let token = auth::format("admin", &secret);
        assert_eq!(token.len(), 14 + 39);
        assert_eq!(auth::parse(&token), Some(("admin", secret)));
    }
    for _ in 0..64 {
        let mut secret = [0u8; 24];
        for byte in &mut secret {
            *byte = rng.next() as u8;
        }
        let id: String = (0..16)
            .map(|_| "0123456789abcdef".as_bytes()[(rng.next() % 16) as usize] as char)
            .collect();
        let token = auth::format(&id, &secret);
        assert_eq!(token.len(), 8 + 16 + 1 + 39);
        assert_eq!(auth::parse(&token), Some((id.as_str(), secret)));
    }
}

#[test]
fn parse_rejects_malformed_tokens() {
    let mut rng = Lcg(23);
    let mut secret = [0u8; 24];
    for byte in &mut secret {
        *byte = rng.next() as u8;
    }
    let valid = auth::format("admin", &secret);
    assert!(auth::parse(&valid).is_some());
    let secret_text = &valid["vdq_pat_admin_".len()..];
    let hex_bad = format!("vdq_pat_0123456789abcdeg_{}", secret_text);
    for bad in [
        "",
        "vdq_pat_",
        "vdq_pat_admin",
        &format!("vdq_pat_adminx_{}", secret_text),
        &format!("vdq_pat_ADMIN_{}", secret_text),
        &format!("vdq_pat_0123456789ABCDEF_{}", secret_text),
        &hex_bad,
        &format!("{valid}a"),
        &format!("vdq_pat_admin_{}", secret_text.to_uppercase()),
    ] {
        assert!(auth::parse(bad).is_none(), "{bad}");
    }
}

#[test]
fn an_exact_pattern_matches_only_itself() {
    let pattern = Pattern::parse("orders").unwrap();
    assert_eq!(pattern, Pattern::Exact("orders".to_owned()));
    let mut rng = Lcg(11);
    for _ in 0..64 {
        let name = rng.name("s");
        assert_eq!(pattern.matches(&name), name == "orders", "{name}");
    }
    assert!(pattern.matches("orders"));
    assert!(!pattern.matches("orders.x"));
}

#[test]
fn a_stem_pattern_matches_every_name_with_that_stem_and_nothing_else() {
    let pattern = Pattern::parse("orders*").unwrap();
    assert_eq!(pattern, Pattern::Stem("orders".to_owned()));
    let mut rng = Lcg(13);
    for _ in 0..64 {
        let name = rng.name("orders");
        assert!(pattern.matches(&name), "{name}");
        let other = rng.name("or");
        assert!(!pattern.matches(&other), "{other}");
    }
    assert!(pattern.matches("orders"));
    assert!(!pattern.matches("or"));
    assert!(!pattern.matches("xorders.x"));
}

#[test]
fn pattern_parse_rejects_a_star_that_is_not_a_single_trailing_final_character() {
    for bad in [
        "", "*", "**", "*a", "a**", "a*b", "*orders*", "orders**", "a*b*",
    ] {
        assert!(Pattern::parse(bad).is_none(), "{bad}");
    }
    assert_eq!(
        Pattern::parse("orders*"),
        Some(Pattern::Stem("orders".to_owned()))
    );
    assert_eq!(
        Pattern::parse("orders"),
        Some(Pattern::Exact("orders".to_owned()))
    );
}

#[test]
fn a_user_token_resolves_through_its_roles() {
    let users = [User {
        name: "u1".to_owned(),
        roles: vec!["publisher".to_owned(), "missing".to_owned()],
    }];
    let roles = [Role {
        name: "publisher".to_owned(),
        grants: vec![grant(
            Permission::Publish,
            Pattern::parse("orders*").unwrap(),
        )],
    }];
    let secret = [9u8; 24];
    let tokens = [record("5f3a9b1c7d2e4f60", "u1", vec![], &secret)];
    let token = auth::format("5f3a9b1c7d2e4f60", &secret);
    let principal = Principal::resolve(&users, &roles, &tokens, &token).unwrap();
    assert!(principal.allowed(Permission::Publish, "orders"));
    assert!(principal.allowed(Permission::Publish, "orders.billing"));
    assert!(!principal.allowed(Permission::Publish, "invoices.x"));
    assert!(!principal.allowed(Permission::Read, "orders.billing"));
    assert_eq!(Principal::resolve(&[], &roles, &tokens, &token), None);
}

#[test]
fn a_tokens_grants_never_widen_the_role_union() {
    let users = [User {
        name: "u1".to_owned(),
        roles: vec!["r".to_owned()],
    }];
    let roles = [Role {
        name: "r".to_owned(),
        grants: vec![grant(
            Permission::Publish,
            Pattern::parse("orders*").unwrap(),
        )],
    }];
    let secret = [4u8; 24];
    let token_grants = vec![
        grant(Permission::Read, Pattern::parse("x").unwrap()),
        grant(
            Permission::Publish,
            Pattern::parse("orders.billing").unwrap(),
        ),
    ];
    let tokens = [record("a1b2c3d4e5f60718", "u1", token_grants, &secret)];
    let token = auth::format("a1b2c3d4e5f60718", &secret);
    let principal = Principal::resolve(&users, &roles, &tokens, &token).unwrap();
    assert!(!principal.allowed(Permission::Read, "x"));
    assert!(principal.allowed(Permission::Publish, "orders.billing"));
    assert!(!principal.allowed(Permission::Publish, "orders.other"));
    assert!(!principal.allowed(Permission::Publish, "x"));
    let mut rng = Lcg(17);
    for _ in 0..32 {
        let stream = rng.name("orders");
        assert_eq!(
            principal.allowed(Permission::Publish, &stream),
            stream == "orders.billing",
            "{stream}"
        );
    }
    let tokens = [record("a1b2c3d4e5f60718", "u1", vec![], &secret)];
    let principal = Principal::resolve(&users, &roles, &tokens, &token).unwrap();
    assert!(principal.allowed(Permission::Publish, "orders.other"));
    assert!(!principal.allowed(Permission::Read, "x"));
}

#[test]
fn resolve_rejects_a_wrong_secret_or_a_missing_user() {
    let users = [User {
        name: "u1".to_owned(),
        roles: vec![],
    }];
    let tokens = [record("a1b2c3d4e5f60718", "u1", vec![], &[9u8; 24])];
    let wrong = auth::format("a1b2c3d4e5f60718", &[8u8; 24]);
    assert!(Principal::resolve(&users, &[], &tokens, &wrong).is_none());
    let ghost = [TokenRecord {
        id: "a1b2c3d4e5f60718".to_owned(),
        secret_hash: auth::hash_secret(&[9u8; 24]),
        user: "gone".to_owned(),
        grants: vec![],
    }];
    let right = auth::format("a1b2c3d4e5f60718", &[9u8; 24]);
    assert!(Principal::resolve(&users, &[], &ghost, &right).is_none());
    assert!(Principal::resolve(&users, &[], &tokens, &right).is_some());
}

#[test]
fn the_admin_passes_everything() {
    let key = b"0123456789abcdef0123456789abcdef";
    let token = auth::admin_token(key);
    let (id, secret) = auth::parse(&token).unwrap();
    assert_eq!(id, "admin");
    let tokens = [record("admin", "admin", vec![], &secret)];
    let principal = Principal::resolve(&[], &[], &tokens, &token).unwrap();
    assert_eq!(principal, Principal::Admin);
    let mut rng = Lcg(19);
    for permission in [
        Permission::Publish,
        Permission::Read,
        Permission::Consume,
        Permission::Manage,
        Permission::Destroy,
        Permission::Users,
        Permission::Tokens,
        Permission::Nodes,
    ] {
        assert!(principal.allowed(permission, "s"));
        for _ in 0..8 {
            assert!(principal.allowed(permission, &rng.name("st")));
        }
    }
    let mut forged_secret = secret;
    forged_secret[0] ^= 1;
    let forged = auth::format("admin", &forged_secret);
    assert!(Principal::resolve(&[], &[], &tokens, &forged).is_none());
}

#[test]
fn the_admin_secret_for_a_fixed_key_is_pinned() {
    let key = b"0123456789abcdef0123456789abcdef";
    let token = auth::admin_token(key);
    let (id, secret) = auth::parse(&token).unwrap();
    assert_eq!(id, "admin");
    assert_eq!(
        secret,
        [
            0xb9, 0x22, 0x02, 0xdc, 0x6a, 0x7b, 0x04, 0x0b, 0xca, 0x29, 0x7d, 0x09, 0x54, 0xb5,
            0xe7, 0x77, 0x40, 0x90, 0x5b, 0xe2, 0x65, 0x8f, 0xff, 0xac,
        ]
    );
}
