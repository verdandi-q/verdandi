use crate::ids::MessageId;
use crate::names;

const PREFIX: &str = "a_";
const MAX_HANDLE: usize = 512;

pub fn encode(stream: &str, id: MessageId) -> String {
    format!("{}{id}", prefix(stream))
}

pub fn prefix(stream: &str) -> String {
    let mut handle = String::with_capacity(PREFIX.len() + stream.len() * 2 + 1);
    handle.push_str(PREFIX);
    for byte in stream.as_bytes() {
        handle.push(hex(byte >> 4));
        handle.push(hex(byte & 0xf));
    }
    handle.push('_');
    handle
}

pub fn decode(text: &str) -> Option<(String, MessageId)> {
    if text.len() > MAX_HANDLE {
        return None;
    }
    let (hex_text, id_text) = text.strip_prefix(PREFIX)?.rsplit_once('_')?;
    if hex_text.len() % 2 != 0 {
        return None;
    }
    let mut stream = String::with_capacity(hex_text.len() / 2);
    for pair in hex_text.as_bytes().as_chunks::<2>().0 {
        stream.push(char::from(nibble(pair[0])? << 4 | nibble(pair[1])?));
    }
    if !names::publishable(&stream) {
        return None;
    }
    Some((stream, id_text.parse().ok()?))
}

fn hex(nibble: u8) -> char {
    char::from(match nibble {
        0..=9 => b'0' + nibble,
        _ => b'a' + nibble - 10,
    })
}

fn nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testkit::*;

    #[test]
    fn handles_round_trip_through_encode_and_decode() {
        for stream in [
            "orders",
            "orders.v2",
            "team-a.eu",
            "orders_2",
            "s".repeat(200).as_str(),
        ] {
            let id = id(5, 1);
            let handle = encode(stream, id);
            assert!(handle.starts_with(PREFIX), "{handle}");
            assert!(handle.len() <= MAX_HANDLE, "{handle}");
            assert_eq!(decode(&handle), Some((stream.to_owned(), id)), "{handle}");
        }
    }

    #[test]
    fn the_handle_prefix_holds_only_the_hex_of_the_stream() {
        assert_eq!(prefix("orders"), "a_6f7264657273_");
        assert_eq!(prefix("team-a.eu"), "a_7465616d2d612e6575_");
    }

    #[test]
    fn decode_refuses_a_bad_handle() {
        let id = id(5, 1);
        let text = id.to_string();
        for bad in [
            "a_".to_owned(),
            format!("a_zz_{text}"),
            "a_6f_xx".to_owned(),
            format!("a_6f3_{text}"),
            text.clone(),
            format!("b_6f_{text}"),
            format!("a__{text}"),
            format!("a_{}_{text}", "6f".repeat(300)),
        ] {
            assert_eq!(decode(&bad), None, "{bad}");
        }
    }
}
