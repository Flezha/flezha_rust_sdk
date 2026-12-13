//! A graph's call to another relay: where it goes ([`CallTarget`], or for a
//! routed end the [`Routed`] envelope each value carries) and the outcome
//! that comes back on the Response channel ([`Response`]).

use std::any::Any;
use std::sync::Arc;

use flz_transport::errors::FlezhaError;
use serde::de::DeserializeOwned;

/// The relay a `call(...)` reaches: a named instance (or a partition group,
/// whose member the request's key chooses), or a factory's instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallTarget {
    pub(crate) target: Option<String>,
    pub(crate) factory: Option<String>,
    pub(crate) create: bool,
    pub(crate) channel: Option<String>,
    pub(crate) answer_channel: Option<String>,
    pub(crate) only: Option<Vec<String>>,
}

impl CallTarget {
    /// The instance, or partition group, named `id`.
    pub fn id(id: impl Into<String>) -> Self {
        Self {
            target: Some(id.into()),
            factory: None,
            create: true,
            channel: None,
            answer_channel: None,
            only: None,
        }
    }

    /// An instance of `factory`: after a `key_by`, the one whose id is the
    /// request's key, started with the request when no instance holds it;
    /// without one, a new steps instance per call.
    pub fn factory(factory: impl Into<String>) -> Self {
        Self {
            target: None,
            factory: Some(factory.into()),
            create: true,
            channel: None,
            answer_channel: None,
            only: None,
        }
    }

    /// A routed end: each value is a [`Routed`] naming its own relay and entry
    /// channel, which must be an instance of one of the factories in `only`
    /// (at most 32). A routed call starts no instance.
    pub fn routed<I: Into<String>>(only: impl IntoIterator<Item = I>) -> Self {
        Self {
            target: None,
            factory: None,
            create: false,
            channel: None,
            answer_channel: None,
            only: Some(only.into_iter().map(Into::into).collect()),
        }
    }

    /// Whether a factory call starts the instance its key names when none
    /// holds it (the default); `false` answers `relay.not_found` instead.
    pub fn create(mut self, create: bool) -> Self {
        self.create = create;
        self
    }

    /// The callee's entry channel the request enters on; its first when unset.
    pub fn channel(mut self, channel: impl Into<String>) -> Self {
        self.channel = Some(channel.into());
        self
    }

    /// The callee's channel whose output answers the call; its first output
    /// for the request when unset.
    pub fn answer_channel(mut self, channel: impl Into<String>) -> Self {
        self.answer_channel = Some(channel.into());
        self
    }
}

/// One request of a routed end: the relay and entry channel it goes to, the
/// key that chooses a partition group's member, and the value, which is all
/// the call sends. It (de)serializes as its value, so a
/// `Response<Routed, A>`'s request holds the value it sent.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Routed {
    pub relay: String,
    pub channel: String,
    pub key: Option<String>,
    pub value: serde_json::Value,
}

impl serde::Serialize for Routed {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.value.serialize(serializer)
    }
}

impl<'de> serde::Deserialize<'de> for Routed {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        Ok(Self {
            value,
            ..Self::default()
        })
    }
}

/// One channel a routed end may reach, in the shape `tools/list` on the
/// controller's MCP endpoint gives it, with its factory, its channel and the
/// argument holding the request value (`None`: the value's properties sit
/// beside `relay` and `key`).
#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
pub struct Callable {
    pub name: String,
    pub description: String,
    #[serde(rename = "inputSchema")]
    pub input_schema: serde_json::Value,
    pub factory: String,
    pub channel: String,
    pub argument: Option<String>,
}

impl Routed {
    /// The bytes a call sends, as a plain output writes its value: a text
    /// value as it stands, anything else as JSON.
    pub(crate) fn payload(&self) -> Vec<u8> {
        match &self.value {
            serde_json::Value::String(text) => text.as_bytes().to_vec(),
            value => value.to_string().into_bytes(),
        }
    }

    /// A sent request read back from its bytes: their JSON, else their text.
    pub(crate) fn sent(bytes: Vec<u8>) -> Self {
        let value = serde_json::from_slice(&bytes).unwrap_or_else(|_| {
            serde_json::Value::String(String::from_utf8_lossy(&bytes).into_owned())
        });
        Self {
            value,
            ..Self::default()
        }
    }

    /// The request a model's tool call names: the entry of `callable` called
    /// `name`, its `arguments` split into relay, key and value as the MCP
    /// endpoint splits them. A name `callable` does not hold is
    /// `relay.not_allowed`.
    pub fn from_tool(
        callable: &[Callable],
        name: &str,
        arguments: serde_json::Value,
    ) -> Result<Self, FlezhaError> {
        let entry = callable
            .iter()
            .find(|entry| entry.name == name)
            .ok_or_else(|| {
                let mut only: Vec<&str> = Vec::new();
                for entry in callable {
                    if !only.contains(&entry.factory.as_str()) {
                        only.push(&entry.factory);
                    }
                }
                flz_core::Code::RelayNotAllowed
                    .with([("target", name.into()), ("only", only.join(", ").into())])
            })?;
        let mut arguments = match arguments {
            serde_json::Value::Object(arguments) => arguments,
            _ => serde_json::Map::new(),
        };
        let mut text = |name: &str| match arguments.remove(name) {
            Some(serde_json::Value::String(text)) => Some(text),
            _ => None,
        };
        let (relay, key) = (text("relay").unwrap_or_default(), text("key"));
        let value = match &entry.argument {
            Some(argument) => arguments.remove(argument).unwrap_or_default(),
            None => serde_json::Value::Object(arguments),
        };
        Ok(Self {
            relay,
            channel: entry.channel.clone(),
            key,
            value,
        })
    }
}

/// The outcome of one call, arriving as an input on the caller's Response
/// channel: the request as the call end wrote it, the callee's answer or the
/// error document that ended the call (`call.timeout` among them), the callee's
/// instance id and whether this call started it.
#[derive(Debug, Clone)]
pub struct Response<Req, Ans> {
    pub request: Req,
    pub result: Result<Ans, FlezhaError>,
    pub target: String,
    pub created: bool,
}

impl<Req, Ans> Response<Req, Ans>
where
    Req: DeserializeOwned + Send + Sync + 'static,
    Ans: DeserializeOwned + Send + Sync + 'static,
{
    /// Read one Response channel payload, as the Response channel does.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        decode_response(bytes)
    }
}

/// Decode one Response channel payload: the envelope, then its request and
/// answer with the rule an entry decodes and an output encodes by.
fn decode_response<Req, Ans>(bytes: &[u8]) -> Result<Response<Req, Ans>, String>
where
    Req: DeserializeOwned + Send + Sync + 'static,
    Ans: DeserializeOwned + Send + Sync + 'static,
{
    let envelope = flz_core::call::Envelope::decode(bytes)?;
    Ok(Response {
        request: decode_value::<Req>(envelope.request)?,
        result: match envelope.result {
            Ok(answer) => Ok(decode_value::<Ans>(answer)?),
            Err(error) => Err(error),
        },
        target: envelope.target,
        created: envelope.created,
    })
}

/// A request or an answer decoded as `input::<T>` decodes its bytes.
fn decode_value<T: DeserializeOwned + Send + Sync + 'static>(bytes: Vec<u8>) -> Result<T, String> {
    let (decode, _parsed) = crate::channel::builder::default_entry_wrap::<T>();
    let value = decode(bytes)?
        .downcast::<T>()
        .unwrap_or_else(|_| unreachable!("the entry decode answers its own type"));
    Ok(Arc::try_unwrap(value)
        .unwrap_or_else(|_| unreachable!("a value just decoded is shared with nobody")))
}

/// The Response channel's entry decode.
pub(crate) fn response_wrap<Req, Ans>() -> crate::channel::EntryWrapFn
where
    Req: DeserializeOwned + Send + Sync + 'static,
    Ans: DeserializeOwned + Send + Sync + 'static,
{
    Arc::new(|bytes: Vec<u8>| {
        decode_response::<Req, Ans>(&bytes).map(|r| Arc::new(r) as Arc<dyn Any + Send + Sync>)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_request_and_a_json_answer_decode_to_their_types() {
        let fixture = r#"{"call":"c","target":"anna-42","created":true,
            "request":"YW5uYS00MjpoZWxsbw==","value":"eyJ0b2tlbnMiOjgxMn0="}"#;
        #[derive(serde::Deserialize, Debug, PartialEq)]
        struct Usage {
            tokens: u32,
        }
        let response: Response<String, Usage> =
            decode_response(fixture.as_bytes()).expect("decodes");
        assert_eq!(response.request, "anna-42:hello");
        assert_eq!(response.result.expect("ok"), Usage { tokens: 812 });
    }

    fn tool(name: &str, channel: &str, argument: Option<&str>) -> Callable {
        Callable {
            name: name.into(),
            description: String::new(),
            input_schema: serde_json::json!({}),
            factory: "pricing".into(),
            channel: channel.into(),
            argument: argument.map(Into::into),
        }
    }

    /// A tool call splits as the MCP endpoint splits it, and a request
    /// reads and writes as its value alone.
    #[test]
    fn a_tool_call_splits_into_relay_key_and_value() {
        let callable = [
            tool("pricing_quote", "quote", None),
            tool("pricing_note", "note", Some("text")),
        ];
        let args = serde_json::json!({"relay": "pricing-eu", "key": "eu", "pair": "EURUSD"});
        let routed = Routed::from_tool(&callable, "pricing_quote", args).expect("listed");
        assert_eq!(
            (routed.relay.as_str(), routed.channel.as_str()),
            ("pricing-eu", "quote")
        );
        assert_eq!(routed.key.as_deref(), Some("eu"));
        assert_eq!(routed.value, serde_json::json!({"pair": "EURUSD"}));
        let note = serde_json::json!({"relay": "pricing-us", "text": "hi"});
        let routed = Routed::from_tool(&callable, "pricing_note", note).expect("listed");
        assert_eq!(serde_json::to_string(&routed).expect("JSON"), r#""hi""#);
        let read: Routed = serde_json::from_str(r#""hi""#).expect("JSON");
        assert_eq!(
            (read.relay.as_str(), read.value),
            ("", serde_json::json!("hi"))
        );

        let err = Routed::from_tool(&callable, "orders_take", serde_json::json!({}))
            .expect_err("not listed");
        assert_eq!(err.code, "relay.not_allowed");
        assert_eq!(
            (err.details["target"].as_str(), err.details["only"].as_str()),
            (Some("orders_take"), Some("pricing"))
        );
    }
}
