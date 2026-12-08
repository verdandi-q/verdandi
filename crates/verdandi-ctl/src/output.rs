use crate::args::Command;

pub fn server_error(bytes: &[u8]) -> String {
    match serde_json::from_slice::<serde_json::Value>(bytes) {
        Ok(value) => value
            .get("error")
            .and_then(|error| error.as_str())
            .map_or_else(|| body_text(bytes), str::to_owned),
        Err(_) => body_text(bytes),
    }
}

pub fn human(command: &Command, bytes: &[u8]) -> Result<String, String> {
    match command {
        Command::Status => status(bytes),
        Command::Publish { .. } => ids(bytes),
        Command::Take { .. } => {
            if bytes.is_empty() {
                return Ok(String::new());
            }
            let value = parse(bytes)?;
            let receipt = value
                .get("receipt")
                .and_then(|receipt| receipt.as_str())
                .ok_or_else(|| "the reply has no receipt".to_owned())?;
            let mut out = format!("receipt {receipt}\n");
            for message in value
                .get("messages")
                .and_then(|messages| messages.as_array())
                .into_iter()
                .flatten()
            {
                out.push_str(
                    message
                        .get("id")
                        .and_then(|id| id.as_str())
                        .unwrap_or_default(),
                );
                out.push('\n');
            }
            Ok(out)
        }
        Command::Ack { .. } | Command::Settle { .. } => Ok("ok\n".to_owned()),
        Command::Read { .. } => {
            let value = parse(bytes)?;
            let mut out = String::new();
            for message in value
                .get("messages")
                .and_then(|messages| messages.as_array())
                .into_iter()
                .flatten()
            {
                let text = serde_json::to_string(message)
                    .map_err(|e| format!("a message is not JSON: {e}"))?;
                out.push_str(&text);
                out.push('\n');
            }
            Ok(out)
        }
        Command::Bulk { .. } => ids(bytes),
        Command::Delete { .. } => {
            let value = parse(bytes)?;
            let deleted = value
                .get("deleted")
                .and_then(|deleted| deleted.as_str())
                .ok_or_else(|| "the reply has no deleted".to_owned())?;
            let up_to = text(value.get("up_to"));
            Ok(format!("deleted {deleted} up_to {up_to}\n"))
        }
        Command::GroupShow { .. } => {
            let value = parse(bytes)?;
            Ok(format!(
                "pending {}, in_flight {}, dead {}, oldest_age {}s, where {}, push {}, token {}, secret {}\n",
                text(value.get("pending")),
                text(value.get("in_flight")),
                text(value.get("dead")),
                text(value.get("oldest_age_s")),
                text(value.get("where")),
                text(value.get("push")),
                flag(value.get("token")),
                flag(value.get("secret")),
            ))
        }
        Command::GroupPatch { .. } => {
            let value = parse(bytes)?;
            Ok(format!(
                "where {}, push {}, token {}, secret {}\n",
                text(value.get("where")),
                text(value.get("push")),
                flag(value.get("token")),
                flag(value.get("secret")),
            ))
        }
        Command::GroupRewind { .. } | Command::GroupRedrive { .. } => Ok("ok\n".to_owned()),
        Command::GroupDelete { .. } => Ok("ok\n".to_owned()),
        Command::Query { .. } => Ok(String::from_utf8_lossy(bytes).into_owned()),
        Command::Schema { .. } => schema(bytes),
        Command::Graphql { .. } => {
            let value = parse(bytes)?;
            let pretty = serde_json::to_string_pretty(&value)
                .map_err(|e| format!("the reply is not JSON: {e}"))?;
            Ok(format!("{pretty}\n"))
        }
        Command::TokenList => {
            let value = parse(bytes)?;
            let tokens = value
                .get("tokens")
                .and_then(|tokens| tokens.as_array())
                .ok_or_else(|| "the reply has no tokens".to_owned())?;
            let mut out = String::new();
            for token in tokens {
                out.push_str(&format!(
                    "{} {} grants={}\n",
                    text(token.get("id")),
                    text(token.get("user")),
                    count(token.get("grants")),
                ));
            }
            Ok(out)
        }
        Command::TokenMint { .. } => {
            let value = parse(bytes)?;
            Ok(format!(
                "id {}\ntoken {}\n",
                text(value.get("id")),
                text(value.get("token")),
            ))
        }
        Command::TokenRevoke { .. } | Command::UserDelete { .. } | Command::RoleDelete { .. } => {
            Ok("ok\n".to_owned())
        }
        Command::UserShow { .. } | Command::UserSet { .. } | Command::UserPatch { .. } => {
            let value = parse(bytes)?;
            Ok(format!(
                "user {} roles {}\n",
                text(value.get("name")),
                joined(value.get("roles")),
            ))
        }
        Command::RoleShow { .. } | Command::RoleSet { .. } | Command::RolePatch { .. } => {
            let value = parse(bytes)?;
            Ok(format!(
                "role {} grants {}\n",
                text(value.get("name")),
                count(value.get("grants")),
            ))
        }
        Command::Whoami => {
            let value = parse(bytes)?;
            Ok(format!(
                "user {} roles {} grants {}\n",
                text(value.get("user")),
                joined(value.get("roles")),
                count(value.get("grants")),
            ))
        }
        Command::NodeShow { .. } => {
            let value = parse(bytes)?;
            Ok(format!(
                "node {} {} member={} live={} draining={} stopping={} segments={}\n",
                text(value.get("id")),
                text(value.get("address")),
                flag(value.get("member")),
                flag(value.get("live")),
                flag(value.get("draining")),
                flag(value.get("stopping")),
                text(value.get("segments")),
            ))
        }
        Command::NodeDrain { .. } => {
            let value = parse(bytes)?;
            match value.get("drain") {
                None | Some(serde_json::Value::Null) => Ok("drain started\n".to_owned()),
                drain => Ok(format!("drain {}\n", text(drain))),
            }
        }
        Command::NodeAcceptLoss { .. } => {
            let value = parse(bytes)?;
            match value.get("accepted") {
                Some(accepted) => Ok(format!("accepted {}\n", text(Some(accepted)))),
                None => Ok("list waits\n".to_owned()),
            }
        }
        Command::NodeChaos { .. } => {
            let value = parse(bytes)?;
            let chaos = value
                .get("chaos")
                .and_then(|chaos| chaos.as_str())
                .unwrap_or_default();
            if chaos.is_empty() {
                Ok("chaos off\n".to_owned())
            } else {
                Ok(format!("chaos {chaos}\n"))
            }
        }
        Command::AdminToken { .. } => Ok(String::new()),
    }
}

fn joined(value: Option<&serde_json::Value>) -> String {
    let roles = value
        .and_then(|value| value.as_array())
        .into_iter()
        .flatten()
        .filter_map(|role| role.as_str())
        .collect::<Vec<_>>();
    if roles.is_empty() {
        "-".to_owned()
    } else {
        roles.join(",")
    }
}

fn count(value: Option<&serde_json::Value>) -> usize {
    value.and_then(|value| value.as_array()).map_or(0, Vec::len)
}

fn ids(bytes: &[u8]) -> Result<String, String> {
    let value = parse(bytes)?;
    let ids = value
        .get("ids")
        .and_then(|ids| ids.as_array())
        .ok_or_else(|| "the reply has no ids".to_owned())?;
    let mut out = String::new();
    for id in ids {
        out.push_str(id.as_str().unwrap_or_default());
        out.push('\n');
    }
    Ok(out)
}

fn schema(bytes: &[u8]) -> Result<String, String> {
    let value = parse(bytes)?;
    let mut out = format!(
        "source {}, messages {}, sampled {}, asOf {}\n",
        text(value.get("source")),
        text(value.get("messages")),
        text(value.get("sampled")),
        text(value.get("asOf")),
    );
    for field in value
        .get("fields")
        .and_then(|fields| fields.as_array())
        .into_iter()
        .flatten()
    {
        let types = field
            .get("types")
            .and_then(|types| types.as_array())
            .into_iter()
            .flatten()
            .filter_map(|kind| kind.as_str())
            .collect::<Vec<_>>()
            .join(",");
        out.push_str(&format!(
            "{} {} present={} nulls={} missing={} nullRate={}\n",
            text(field.get("path")),
            types,
            text(field.get("present")),
            text(field.get("nulls")),
            text(field.get("missing")),
            text(field.get("nullRate")),
        ));
    }
    Ok(out)
}

fn text(value: Option<&serde_json::Value>) -> String {
    match value {
        None | Some(serde_json::Value::Null) => "null".to_owned(),
        Some(value) => value
            .as_str()
            .map_or_else(|| value.to_string(), str::to_owned),
    }
}

fn flag(value: Option<&serde_json::Value>) -> &'static str {
    if value.and_then(|value| value.as_bool()).unwrap_or(false) {
        "true"
    } else {
        "false"
    }
}

fn status(bytes: &[u8]) -> Result<String, String> {
    let value = parse(bytes)?;
    let mut out = String::new();
    for warning in value
        .get("warnings")
        .and_then(|warnings| warnings.as_array())
        .into_iter()
        .flatten()
    {
        out.push_str(warning.as_str().unwrap_or_default());
        out.push('\n');
    }
    let copies = value
        .get("copies")
        .ok_or_else(|| "the reply has no copies".to_owned())?;
    let ack_count = copies
        .get("ack_count")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let target = copies.get("target").and_then(|v| v.as_u64()).unwrap_or(0);
    let floor = copies.get("floor").and_then(|v| v.as_u64()).unwrap_or(0);
    out.push_str(&format!(
        "copies ack_count={ack_count} target={target} floor={floor}"
    ));
    let why = copies
        .get("why")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    if !why.is_empty() {
        out.push_str(&format!(" ({why})"));
    }
    out.push('\n');
    Ok(out)
}

fn parse(bytes: &[u8]) -> Result<serde_json::Value, String> {
    serde_json::from_slice(bytes).map_err(|e| format!("the reply is not JSON: {e}"))
}

fn body_text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).trim_end().to_owned()
}
