use std::path::PathBuf;

use reqwest::header::HeaderValue;
use serde_json::Value;

use verdandi_core::lease::Receipt;
use verdandi_core::names;

pub const HELP: &str = concat!(
    "verdandictl [GLOBAL] <COMMAND> [ARGS]\n",
    "\n",
    "Globals:\n",
    "  --url URL        the node URL (VERDANDI_URL, default http://127.0.0.1:8080)\n",
    "  --token TOKEN    a bearer token (VERDANDI_TOKEN)\n",
    "  --json           print the response body unchanged\n",
    "  --timeout SECS   the request timeout (default 30)\n",
    "  --help           show this help\n",
    "  --version        show the version\n",
    "\n",
    "Commands:\n",
    "  status\n",
    "  publish STREAM [--file F | --value JSON | --stdin] [--idempotency-key K] [--delay S]\n",
    "  take STREAM --group G [--limit N] [--lease S] [--wait S] [--max-bytes B]\n",
    "  ack RECEIPT [IDS...]\n",
    "  settle RECEIPT [--ack ID] [--nack ID] [--dead ID] [--delay S] [--extend S] [--reply JSON]\n",
    "  read STREAM [--from FROM] [--limit N]\n",
    "  bulk --file F\n",
    "  delete STREAM --confirm STREAM\n",
    "  group show G\n",
    "  group patch G --file F\n",
    "  group rewind G --from FROM\n",
    "  group redrive G\n",
    "  group delete G\n",
    "  query --stream S [--where F] [--since T] [--until T] [--as-of ID] [--limit N] [--format json|ndjson|csv]\n",
    "  schema STREAM\n",
    "  graphql QUERY | --file F\n",
    "  token list\n",
    "  token mint --file F\n",
    "  token revoke ID\n",
    "  user show U\n",
    "  user set U --file F\n",
    "  user patch U --file F\n",
    "  user delete U\n",
    "  role show R\n",
    "  role set R --file F\n",
    "  role patch R --file F\n",
    "  role delete R\n",
    "  whoami\n",
    "  node show ID\n",
    "  node drain ID\n",
    "  node accept-loss ID --confirm ID\n",
    "  node chaos ID [SPEC]\n",
    "  admin-token [--key KEY | --key-file F]\n",
);

pub struct Globals {
    pub url: String,
    pub token: Option<String>,
    pub json: bool,
    pub timeout: u64,
}

pub enum Action {
    Help,
    Version,
    Run(Globals, Box<Command>),
}

pub enum Source {
    File(PathBuf),
    Value(String),
    Stdin,
}

pub enum Command {
    Status,
    Publish {
        stream: String,
        source: Source,
        idempotency_key: Option<String>,
        delay: Option<String>,
    },
    Take {
        stream: String,
        group: String,
        limit: Option<u64>,
        lease: Option<u64>,
        wait: Option<u64>,
        max_bytes: Option<u64>,
    },
    Ack {
        receipt: String,
        ids: Vec<String>,
    },
    Settle {
        receipt: String,
        ack: Vec<String>,
        nack: Vec<String>,
        dead: Vec<String>,
        delay: Option<u64>,
        extend: Option<u64>,
        reply: Option<Value>,
    },
    Read {
        stream: String,
        from: Option<String>,
        limit: Option<u64>,
    },
    Bulk {
        file: PathBuf,
    },
    Delete {
        stream: String,
        confirm: String,
    },
    GroupShow {
        group: String,
    },
    GroupRewind {
        group: String,
        from: String,
    },
    GroupRedrive {
        group: String,
    },
    GroupPatch {
        group: String,
        file: PathBuf,
    },
    GroupDelete {
        group: String,
    },
    Query {
        stream: String,
        filter: Option<String>,
        since: Option<String>,
        until: Option<String>,
        as_of: Option<String>,
        limit: Option<u64>,
        format: Option<String>,
    },
    Schema {
        stream: String,
    },
    Graphql {
        source: Source,
    },
    TokenList,
    TokenMint {
        file: PathBuf,
    },
    TokenRevoke {
        id: String,
    },
    UserShow {
        user: String,
    },
    UserSet {
        user: String,
        file: PathBuf,
    },
    UserPatch {
        user: String,
        file: PathBuf,
    },
    UserDelete {
        user: String,
    },
    RoleShow {
        role: String,
    },
    RoleSet {
        role: String,
        file: PathBuf,
    },
    RolePatch {
        role: String,
        file: PathBuf,
    },
    RoleDelete {
        role: String,
    },
    Whoami,
    NodeShow {
        node: String,
    },
    NodeDrain {
        node: String,
    },
    NodeAcceptLoss {
        node: String,
        confirm: String,
    },
    NodeChaos {
        node: String,
        spec: Option<String>,
    },
    AdminToken {
        key: Option<String>,
        key_file: Option<PathBuf>,
    },
}

pub struct Usage(String);

impl std::fmt::Display for Usage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

pub fn parse<I: IntoIterator<Item = String>>(args: I) -> Result<Action, Usage> {
    let mut args = args.into_iter();
    let mut globals = Globals {
        url: std::env::var("VERDANDI_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".to_owned()),
        token: std::env::var("VERDANDI_TOKEN").ok(),
        json: false,
        timeout: 30,
    };
    let mut rest = Vec::new();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" => return Ok(Action::Help),
            "--version" => return Ok(Action::Version),
            "--json" => globals.json = true,
            "--url" => globals.url = value(&mut args, "--url")?,
            "--token" => globals.token = Some(value(&mut args, "--token")?),
            "--timeout" => {
                let secs = number(value(&mut args, "--timeout")?, "--timeout")?;
                if secs == 0 {
                    return Err(Usage("--timeout must be at least 1".to_owned()));
                }
                globals.timeout = secs;
            }
            other if other.starts_with('-') => {
                return Err(Usage(format!("unknown option {other}; run --help")));
            }
            other => {
                rest.push(other.to_owned());
                rest.extend(args);
                break;
            }
        }
    }
    let (name, args) = rest
        .split_first()
        .ok_or_else(|| Usage(format!("no command; run --help\n\n{HELP}")))?;
    Ok(Action::Run(globals, Box::new(command(name, args)?)))
}

fn command(name: &str, args: &[String]) -> Result<Command, Usage> {
    match name {
        "status" => {
            if let Some(arg) = args.first() {
                return Err(Usage(format!("status takes no arguments, not {arg}")));
            }
            Ok(Command::Status)
        }
        "publish" => publish(args),
        "take" => take(args),
        "ack" => ack(args),
        "settle" => settle(args),
        "read" => read(args),
        "bulk" => bulk(args),
        "delete" => delete(args),
        "group" => group(args),
        "query" => query(args),
        "schema" => schema(args),
        "graphql" => graphql(args),
        "token" => token(args),
        "user" => user(args),
        "role" => role(args),
        "whoami" => whoami(args),
        "node" => node(args),
        "admin-token" => admin_token(args),
        other => Err(Usage(format!("unknown command {other}; run --help"))),
    }
}

fn publish(args: &[String]) -> Result<Command, Usage> {
    let mut stream = None;
    let mut file = None;
    let mut value = None;
    let mut stdin = false;
    let mut idempotency_key = None;
    let mut delay = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--file" => file = Some(PathBuf::from(next(&mut args, "--file")?)),
            "--value" => value = Some(next(&mut args, "--value")?),
            "--stdin" => stdin = true,
            "--idempotency-key" => {
                let key = next(&mut args, "--idempotency-key")?;
                header_value(&key, "--idempotency-key")?;
                idempotency_key = Some(key);
            }
            "--delay" => delay = Some(next(&mut args, "--delay")?),
            other if other.starts_with('-') => {
                return Err(Usage(format!("publish does not take {other}")));
            }
            other => {
                if stream.replace(other.to_owned()).is_some() {
                    return Err(Usage("publish takes one stream".to_owned()));
                }
            }
        }
    }
    let stream = stream.ok_or_else(|| Usage("publish needs a stream".to_owned()))?;
    let stream = publishable_stream(stream)?;
    let sources = usize::from(file.is_some()) + usize::from(value.is_some()) + usize::from(stdin);
    if sources != 1 {
        return Err(Usage(
            "publish takes exactly one of --file, --value or --stdin".to_owned(),
        ));
    }
    let source = match (file, value, stdin) {
        (Some(file), _, _) => Source::File(file),
        (_, Some(value), _) => Source::Value(value),
        (_, _, true) => Source::Stdin,
        _ => unreachable!("exactly one source"),
    };
    Ok(Command::Publish {
        stream,
        source,
        idempotency_key,
        delay,
    })
}

fn take(args: &[String]) -> Result<Command, Usage> {
    let mut stream = None;
    let mut group = None;
    let mut limit = None;
    let mut lease = None;
    let mut wait = None;
    let mut max_bytes = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--group" => group = Some(next(&mut args, "--group")?),
            "--limit" => limit = Some(number(next(&mut args, "--limit")?, "--limit")?),
            "--lease" => lease = Some(number(next(&mut args, "--lease")?, "--lease")?),
            "--wait" => wait = Some(number(next(&mut args, "--wait")?, "--wait")?),
            "--max-bytes" => {
                max_bytes = Some(number(next(&mut args, "--max-bytes")?, "--max-bytes")?);
            }
            other if other.starts_with('-') => {
                return Err(Usage(format!("take does not take {other}")));
            }
            other => {
                if stream.replace(other.to_owned()).is_some() {
                    return Err(Usage("take takes one stream".to_owned()));
                }
            }
        }
    }
    let stream = stream.ok_or_else(|| Usage("take needs a stream".to_owned()))?;
    let stream = take_selector(stream)?;
    let group = group.ok_or_else(|| Usage("take needs --group".to_owned()))?;
    let group = group_name(group)?;
    Ok(Command::Take {
        stream,
        group,
        limit,
        lease,
        wait,
        max_bytes,
    })
}

fn ack(args: &[String]) -> Result<Command, Usage> {
    let mut receipt = None;
    let mut ids = Vec::new();
    for arg in args {
        if arg.starts_with('-') {
            return Err(Usage(format!("ack does not take {arg}")));
        }
        if receipt.is_none() {
            receipt = Some(arg.clone());
        } else {
            ids.push(arg.clone());
        }
    }
    let receipt = receipt.ok_or_else(|| Usage("ack needs a receipt".to_owned()))?;
    let receipt = receipt_id(receipt)?;
    Ok(Command::Ack { receipt, ids })
}

fn settle(args: &[String]) -> Result<Command, Usage> {
    let mut receipt = None;
    let mut ack = Vec::new();
    let mut nack = Vec::new();
    let mut dead = Vec::new();
    let mut delay = None;
    let mut extend = None;
    let mut reply = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--ack" => ack.push(next(&mut args, "--ack")?),
            "--nack" => nack.push(next(&mut args, "--nack")?),
            "--dead" => dead.push(next(&mut args, "--dead")?),
            "--delay" => {
                delay = Some(number(next(&mut args, "--delay")?, "--delay")?);
            }
            "--extend" => {
                extend = Some(number(next(&mut args, "--extend")?, "--extend")?);
            }
            "--reply" => {
                let text = next(&mut args, "--reply")?;
                let parsed = serde_json::from_str(&text)
                    .map_err(|e| Usage(format!("--reply is not JSON: {e}")))?;
                reply = Some(parsed);
            }
            other if other.starts_with('-') => {
                return Err(Usage(format!("settle does not take {other}")));
            }
            other => {
                if receipt.replace(other.to_owned()).is_some() {
                    return Err(Usage("settle takes one receipt".to_owned()));
                }
            }
        }
    }
    let receipt = receipt.ok_or_else(|| Usage("settle needs a receipt".to_owned()))?;
    let receipt = receipt_id(receipt)?;
    if delay.is_some() && nack.is_empty() {
        return Err(Usage("--delay needs at least one --nack".to_owned()));
    }
    Ok(Command::Settle {
        receipt,
        ack,
        nack,
        dead,
        delay,
        extend,
        reply,
    })
}

fn read(args: &[String]) -> Result<Command, Usage> {
    let mut stream = None;
    let mut from = None;
    let mut limit = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--from" => from = Some(next(&mut args, "--from")?),
            "--limit" => limit = Some(number(next(&mut args, "--limit")?, "--limit")?),
            other if other.starts_with('-') => {
                return Err(Usage(format!("read does not take {other}")));
            }
            other => {
                if stream.replace(other.to_owned()).is_some() {
                    return Err(Usage("read takes one stream".to_owned()));
                }
            }
        }
    }
    let stream = stream.ok_or_else(|| Usage("read needs a stream".to_owned()))?;
    let stream = stream_name(stream)?;
    Ok(Command::Read {
        stream,
        from,
        limit,
    })
}

fn bulk(args: &[String]) -> Result<Command, Usage> {
    let mut file = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--file" => file = Some(PathBuf::from(next(&mut args, "--file")?)),
            other => return Err(Usage(format!("bulk does not take {other}"))),
        }
    }
    let file = file.ok_or_else(|| Usage("bulk needs --file".to_owned()))?;
    Ok(Command::Bulk { file })
}

fn delete(args: &[String]) -> Result<Command, Usage> {
    let mut stream = None;
    let mut confirm = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--confirm" => confirm = Some(next(&mut args, "--confirm")?),
            other if other.starts_with('-') => {
                return Err(Usage(format!("delete does not take {other}")));
            }
            other => {
                if stream.replace(other.to_owned()).is_some() {
                    return Err(Usage("delete takes one stream".to_owned()));
                }
            }
        }
    }
    let stream = stream.ok_or_else(|| Usage("delete needs a stream".to_owned()))?;
    let stream = stream_name(stream)?;
    let confirm = confirm.ok_or_else(|| Usage("delete needs --confirm".to_owned()))?;
    if confirm != stream {
        return Err(Usage(format!("--confirm must be {stream}, not {confirm}")));
    }
    Ok(Command::Delete { stream, confirm })
}

fn group(args: &[String]) -> Result<Command, Usage> {
    let (sub, rest) = args
        .split_first()
        .ok_or_else(|| Usage("group needs show, patch, rewind, redrive or delete".to_owned()))?;
    match sub.as_str() {
        "show" => Ok(Command::GroupShow {
            group: group_name(one(rest, "group show", "group")?)?,
        }),
        "delete" => Ok(Command::GroupDelete {
            group: group_name(one(rest, "group delete", "group")?)?,
        }),
        "redrive" => Ok(Command::GroupRedrive {
            group: group_name(one(rest, "group redrive", "group")?)?,
        }),
        "rewind" => {
            let mut group = None;
            let mut from = None;
            let mut rest = rest.iter();
            while let Some(arg) = rest.next() {
                match arg.as_str() {
                    "--from" => from = Some(next(&mut rest, "--from")?),
                    other if other.starts_with('-') => {
                        return Err(Usage(format!("group rewind does not take {other}")));
                    }
                    other => {
                        if group.replace(other.to_owned()).is_some() {
                            return Err(Usage("group rewind takes one group".to_owned()));
                        }
                    }
                }
            }
            let group = group.ok_or_else(|| Usage("group rewind needs a group".to_owned()))?;
            let group = group_name(group)?;
            let from = from.ok_or_else(|| Usage("group rewind needs --from".to_owned()))?;
            Ok(Command::GroupRewind { group, from })
        }
        "patch" => {
            let mut group = None;
            let mut file = None;
            let mut rest = rest.iter();
            while let Some(arg) = rest.next() {
                match arg.as_str() {
                    "--file" => file = Some(PathBuf::from(next(&mut rest, "--file")?)),
                    other if other.starts_with('-') => {
                        return Err(Usage(format!("group patch does not take {other}")));
                    }
                    other => {
                        if group.replace(other.to_owned()).is_some() {
                            return Err(Usage("group patch takes one group".to_owned()));
                        }
                    }
                }
            }
            let group = group.ok_or_else(|| Usage("group patch needs a group".to_owned()))?;
            let group = group_name(group)?;
            let file = file.ok_or_else(|| Usage("group patch needs --file".to_owned()))?;
            Ok(Command::GroupPatch { group, file })
        }
        other => Err(Usage(format!(
            "group does not take {other}; use show, patch, rewind, redrive or delete"
        ))),
    }
}

fn query(args: &[String]) -> Result<Command, Usage> {
    let mut stream = None;
    let mut filter = None;
    let mut since = None;
    let mut until = None;
    let mut as_of = None;
    let mut limit = None;
    let mut format = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--stream" => stream = Some(next(&mut args, "--stream")?),
            "--where" => filter = Some(next(&mut args, "--where")?),
            "--since" => since = Some(next(&mut args, "--since")?),
            "--until" => until = Some(next(&mut args, "--until")?),
            "--as-of" => as_of = Some(next(&mut args, "--as-of")?),
            "--limit" => limit = Some(number(next(&mut args, "--limit")?, "--limit")?),
            "--format" => {
                let text = next(&mut args, "--format")?;
                if !matches!(text.as_str(), "json" | "ndjson" | "csv") {
                    return Err(Usage(format!(
                        "--format takes json, ndjson or csv, not {text}"
                    )));
                }
                format = Some(text);
            }
            other => return Err(Usage(format!("query does not take {other}"))),
        }
    }
    let stream = stream.ok_or_else(|| Usage("query needs --stream".to_owned()))?;
    Ok(Command::Query {
        stream,
        filter,
        since,
        until,
        as_of,
        limit,
        format,
    })
}

fn schema(args: &[String]) -> Result<Command, Usage> {
    Ok(Command::Schema {
        stream: stream_name(one(args, "schema", "stream")?)?,
    })
}

fn graphql(args: &[String]) -> Result<Command, Usage> {
    let mut query = None;
    let mut file = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--file" => file = Some(PathBuf::from(next(&mut args, "--file")?)),
            other if other.starts_with('-') => {
                return Err(Usage(format!("graphql does not take {other}")));
            }
            other => {
                if query.replace(other.to_owned()).is_some() {
                    return Err(Usage("graphql takes one query".to_owned()));
                }
            }
        }
    }
    let source = match (query, file) {
        (Some(query), None) => Source::Value(query),
        (None, Some(file)) => Source::File(file),
        (Some(_), Some(_)) => {
            return Err(Usage(
                "graphql takes a query or --file, not both".to_owned(),
            ));
        }
        (None, None) => return Err(Usage("graphql needs a query or --file".to_owned())),
    };
    Ok(Command::Graphql { source })
}

fn token(args: &[String]) -> Result<Command, Usage> {
    let (sub, rest) = args
        .split_first()
        .ok_or_else(|| Usage("token needs list, mint or revoke".to_owned()))?;
    match sub.as_str() {
        "list" => {
            if let Some(arg) = rest.first() {
                return Err(Usage(format!("token list takes no arguments, not {arg}")));
            }
            Ok(Command::TokenList)
        }
        "mint" => {
            let mut file = None;
            let mut rest = rest.iter();
            while let Some(arg) = rest.next() {
                match arg.as_str() {
                    "--file" => file = Some(PathBuf::from(next(&mut rest, "--file")?)),
                    other => return Err(Usage(format!("token mint does not take {other}"))),
                }
            }
            let file = file.ok_or_else(|| Usage("token mint needs --file".to_owned()))?;
            Ok(Command::TokenMint { file })
        }
        "revoke" => Ok(Command::TokenRevoke {
            id: token_id(one(rest, "token revoke", "id")?)?,
        }),
        other => Err(Usage(format!(
            "token does not take {other}; use list, mint or revoke"
        ))),
    }
}

fn user(args: &[String]) -> Result<Command, Usage> {
    let (sub, rest) = args
        .split_first()
        .ok_or_else(|| Usage("user needs show, set, patch or delete".to_owned()))?;
    match sub.as_str() {
        "show" => Ok(Command::UserShow {
            user: user_name(one(rest, "user show", "user")?)?,
        }),
        "delete" => Ok(Command::UserDelete {
            user: user_name(one(rest, "user delete", "user")?)?,
        }),
        "set" => {
            let (user, file) = named_file(rest, "user set", "user")?;
            Ok(Command::UserSet {
                user: user_name(user)?,
                file,
            })
        }
        "patch" => {
            let (user, file) = named_file(rest, "user patch", "user")?;
            Ok(Command::UserPatch {
                user: user_name(user)?,
                file,
            })
        }
        other => Err(Usage(format!(
            "user does not take {other}; use show, set, patch or delete"
        ))),
    }
}

fn role(args: &[String]) -> Result<Command, Usage> {
    let (sub, rest) = args
        .split_first()
        .ok_or_else(|| Usage("role needs show, set, patch or delete".to_owned()))?;
    match sub.as_str() {
        "show" => Ok(Command::RoleShow {
            role: user_name(one(rest, "role show", "role")?)?,
        }),
        "delete" => Ok(Command::RoleDelete {
            role: user_name(one(rest, "role delete", "role")?)?,
        }),
        "set" => {
            let (role, file) = named_file(rest, "role set", "role")?;
            Ok(Command::RoleSet {
                role: user_name(role)?,
                file,
            })
        }
        "patch" => {
            let (role, file) = named_file(rest, "role patch", "role")?;
            Ok(Command::RolePatch {
                role: user_name(role)?,
                file,
            })
        }
        other => Err(Usage(format!(
            "role does not take {other}; use show, set, patch or delete"
        ))),
    }
}

fn whoami(args: &[String]) -> Result<Command, Usage> {
    if let Some(arg) = args.first() {
        return Err(Usage(format!("whoami takes no arguments, not {arg}")));
    }
    Ok(Command::Whoami)
}

fn node(args: &[String]) -> Result<Command, Usage> {
    let (sub, rest) = args
        .split_first()
        .ok_or_else(|| Usage("node needs show, drain, accept-loss or chaos".to_owned()))?;
    match sub.as_str() {
        "show" => Ok(Command::NodeShow {
            node: node_id(one(rest, "node show", "node id")?)?,
        }),
        "drain" => Ok(Command::NodeDrain {
            node: node_id(one(rest, "node drain", "node id")?)?,
        }),
        "accept-loss" => {
            let mut node = None;
            let mut confirm = None;
            let mut rest = rest.iter();
            while let Some(arg) = rest.next() {
                match arg.as_str() {
                    "--confirm" => confirm = Some(next(&mut rest, "--confirm")?),
                    other if other.starts_with('-') => {
                        return Err(Usage(format!("node accept-loss does not take {other}")));
                    }
                    other => {
                        if node.replace(other.to_owned()).is_some() {
                            return Err(Usage("node accept-loss takes one node id".to_owned()));
                        }
                    }
                }
            }
            let node = node.ok_or_else(|| Usage("node accept-loss needs a node id".to_owned()))?;
            let node = node_id(node)?;
            let confirm =
                confirm.ok_or_else(|| Usage("node accept-loss needs --confirm".to_owned()))?;
            let confirm = node_id(confirm)?;
            if confirm != node {
                return Err(Usage(format!("--confirm must be {node}, not {confirm}")));
            }
            Ok(Command::NodeAcceptLoss { node, confirm })
        }
        "chaos" => {
            let mut node = None;
            let mut spec = None;
            for arg in rest {
                if arg.starts_with('-') {
                    return Err(Usage(format!("node chaos does not take {arg}")));
                }
                if node.is_none() {
                    node = Some(node_id(arg.clone())?);
                } else if spec.is_none() {
                    spec = Some(arg.clone());
                } else {
                    return Err(Usage(
                        "node chaos takes a node id and an optional spec".to_owned(),
                    ));
                }
            }
            let node = node.ok_or_else(|| Usage("node chaos needs a node id".to_owned()))?;
            Ok(Command::NodeChaos { node, spec })
        }
        other => Err(Usage(format!(
            "node does not take {other}; use show, drain, accept-loss or chaos"
        ))),
    }
}

fn admin_token(args: &[String]) -> Result<Command, Usage> {
    let mut key = None;
    let mut key_file = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--key" => key = Some(next(&mut args, "--key")?),
            "--key-file" => key_file = Some(PathBuf::from(next(&mut args, "--key-file")?)),
            other => return Err(Usage(format!("admin-token does not take {other}"))),
        }
    }
    if key.is_some() && key_file.is_some() {
        return Err(Usage(
            "admin-token takes --key or --key-file, not both".to_owned(),
        ));
    }
    Ok(Command::AdminToken { key, key_file })
}

fn named_file(args: &[String], command: &str, what: &str) -> Result<(String, PathBuf), Usage> {
    let mut name = None;
    let mut file = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--file" => file = Some(PathBuf::from(next(&mut args, "--file")?)),
            other if other.starts_with('-') => {
                return Err(Usage(format!("{command} does not take {other}")));
            }
            other => {
                if name.replace(other.to_owned()).is_some() {
                    return Err(Usage(format!("{command} takes one {what}")));
                }
            }
        }
    }
    let name = name.ok_or_else(|| Usage(format!("{command} needs a {what}")))?;
    let file = file.ok_or_else(|| Usage(format!("{command} needs --file")))?;
    Ok((name, file))
}

fn one(args: &[String], command: &str, what: &str) -> Result<String, Usage> {
    let mut found = None;
    for arg in args {
        if arg.starts_with('-') {
            return Err(Usage(format!("{command} does not take {arg}")));
        }
        if found.replace(arg.clone()).is_some() {
            return Err(Usage(format!("{command} takes one {what}")));
        }
    }
    found.ok_or_else(|| Usage(format!("{command} needs a {what}")))
}

fn value<I: Iterator<Item = String>>(args: &mut I, flag: &str) -> Result<String, Usage> {
    let value = args
        .next()
        .ok_or_else(|| Usage(format!("{flag} needs a value")))?;
    if value.starts_with("--") {
        return Err(Usage(format!("{flag} needs a value")));
    }
    Ok(value)
}

fn next(args: &mut std::slice::Iter<'_, String>, flag: &str) -> Result<String, Usage> {
    let value = args
        .next()
        .cloned()
        .ok_or_else(|| Usage(format!("{flag} needs a value")))?;
    if value.starts_with("--") {
        return Err(Usage(format!("{flag} needs a value")));
    }
    Ok(value)
}

fn number<T: std::str::FromStr>(text: String, flag: &str) -> Result<T, Usage> {
    text.parse()
        .map_err(|_| Usage(format!("{flag} needs a whole number, not {text}")))
}

fn publishable_stream(value: String) -> Result<String, Usage> {
    if names::publishable(&value) {
        Ok(value)
    } else {
        Err(Usage(format!("{value} is not a publishable stream")))
    }
}

fn stream_name(value: String) -> Result<String, Usage> {
    if names::valid_name(&value) {
        Ok(value)
    } else {
        Err(Usage(format!("{value} is not a stream name")))
    }
}

fn take_selector(value: String) -> Result<String, Usage> {
    if names::valid_pattern(&value) {
        Ok(value)
    } else {
        Err(Usage(format!("{value} is not a stream selector")))
    }
}

fn group_name(value: String) -> Result<String, Usage> {
    if names::valid_group(&value) {
        Ok(value)
    } else {
        Err(Usage(format!("{value} is not a group name")))
    }
}

fn receipt_id(value: String) -> Result<String, Usage> {
    value
        .parse::<Receipt>()
        .map(|receipt| receipt.to_string())
        .map_err(|_| Usage(format!("{value} is not a receipt")))
}

fn node_id(value: String) -> Result<String, Usage> {
    value
        .parse::<u64>()
        .map(|id| id.to_string())
        .map_err(|_| Usage(format!("{value} is not a node id")))
}

fn token_id(value: String) -> Result<String, Usage> {
    let hex = !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
    if hex {
        Ok(value)
    } else {
        Err(Usage(format!("{value} is not a token id")))
    }
}

fn user_name(value: String) -> Result<String, Usage> {
    if valid_human_name(&value) {
        Ok(value)
    } else {
        Err(Usage(format!("{value} is not a user or role name")))
    }
}

fn valid_human_name(value: &str) -> bool {
    if value.is_empty() || value.len() > names::MAX_NAME_BYTES || value == "." || value == ".." {
        return false;
    }
    value.chars().all(|c| {
        !(c == '/'
            || c == '\\'
            || c == '?'
            || c == '#'
            || c == '%'
            || c.is_whitespace()
            || c.is_control())
    })
}

fn header_value(value: &str, flag: &str) -> Result<(), Usage> {
    value
        .parse::<HeaderValue>()
        .map(|_| ())
        .map_err(|e| Usage(format!("{flag} is not a header value: {e}")))
}
