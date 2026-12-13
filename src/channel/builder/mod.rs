//! Producer-first fluent graph builder.
//!
//! `c.input::<T>("name").into::<A>().into::<B>().output_named("plugin")` — `.into`
//! wires a consumer and returns that tasklet's **output stream handle**
//! ([`Stream`]), so a linear pipeline is one chained expression. Branching is
//! handle reuse or the equivalent [`Stream::branch`] sugar; fan-in is two
//! streams naming the same consumer node.
//!
//! What the types enforce: `.into::<S>()` requires `S: Tasklet<Input = T>`,
//! so a mismatched consumer fires at the call site; channel payload types come
//! from the producer's declared `Output`, never a user-supplied token;
//! and a handle borrows the builder (`Stream<'b, T>` is `Copy`), so using one
//! after the topology freezes at registration is a compile error rather than a
//! runtime failure.

mod issue;
mod merge;
mod state;
mod stream;

use std::any::{Any, TypeId};
use std::cell::RefCell;
use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::Arc;

use flz_core::host::HostCodec;
pub use issue::TopologyIssue;
pub use merge::{Merge, MergeSource};
use serde::de::DeserializeOwned;
pub use state::{
    BuildCellArgs, CellBuilder, CellsForFn, DeserializeStateFn, ErasedFn, SerializeStateFn,
};
pub(crate) use state::{BuilderState, ChannelEntry, TaskletEntry};
pub(crate) use stream::default_plugin_serializer;
pub use stream::{EntryStream, EntryTarget, NodeTarget, Stream, StreamTarget};

use crate::channel::ChannelKind;

/// Builder collected by `Relay::channels`. Internal state turns into a
/// frozen `RelayTopology` at `build_topology` time. Stream handles hold a
/// shared reference to the builder, so its interior is a `RefCell`.
pub struct ChannelBuilder {
    pub(crate) state: RefCell<BuilderState>,
}

impl ChannelBuilder {
    pub(crate) fn new() -> Self {
        Self {
            state: RefCell::new(BuilderState {
                channels: Vec::new(),
                tasklets: Vec::new(),
                tasklet_name_to_id: HashMap::new(),
                pending: Vec::new(),
                merge_groups: 0,
            }),
        }
    }

    /// Freeze: hand the collected state to `build_topology`. Consuming the
    /// builder here is what invalidates every outstanding stream handle — they
    /// borrow it, so a handle used after the freeze is a compile error.
    pub(crate) fn into_state(self) -> BuilderState {
        self.state.into_inner()
    }

    /// Declare the entry channel fed by the controller — the relay's
    /// external input address, so its name is explicit and mandatory.
    ///
    /// Any payload type is accepted. `Vec<u8>` is delivered unchanged and
    /// `String` UTF-8-decoded (invalid UTF-8 is dropped and logged); any other
    /// `T` is deserialized at the entry edge from the wire bytes with the
    /// SDK's default JSON codec (`serde_json`). A failing parse is classified
    /// like a failing invocation and rides this channel's retry→DLQ ladder.
    /// For a non-JSON wire format, use
    /// [`input_with`](ChannelBuilder::input_with).
    pub fn input<T: DeserializeOwned + Send + Sync + 'static>(
        &self,
        name: &'static str,
    ) -> EntryStream<'_, T> {
        let (wrap, parsed) = default_entry_wrap::<T>();
        self.entry_channel(name, wrap, parsed, codec_of::<T>())
    }

    /// Declare the entry channel with a custom `bytes → T` parser, replacing
    /// the default JSON codec of [`input`](ChannelBuilder::input).
    ///
    /// The parser MUST be deterministic — the same bytes always produce the
    /// same value, with no ambient reads (time, randomness, I/O) — the same
    /// contract output serializers carry. A returned `Err` is classified like
    /// a failing invocation and rides this channel's retry→DLQ ladder.
    pub fn input_with<T, P>(&self, name: &'static str, parser: P) -> EntryStream<'_, T>
    where
        T: Send + Sync + 'static,
        P: Fn(Vec<u8>) -> Result<T, String> + Send + Sync + 'static,
    {
        let wrap: crate::channel::EntryWrapFn = Arc::new(move |bytes: Vec<u8>| {
            parser(bytes).map(|v| Arc::new(v) as Arc<dyn Any + Send + Sync>)
        });
        self.entry_channel(name, wrap, true, HostCodec::Custom)
    }

    /// Open a **merged** subscription: one tasklet fed by two or more source
    /// channels, each supplying a mapping from its payload into the
    /// tasklet's `Input` sum type (`multi-input-tasklets`).
    ///
    /// ```ignore
    /// c.merge::<SignalInput>()
    ///     .from(ticker, SignalInput::Ticker)
    ///     .from(config, SignalInput::Config)
    ///     .into::<DetectorTasklet>();
    /// ```
    ///
    /// Sources may be entry streams (sealed payloads) or another tasklet's
    /// output stream, freely mixed, on either kind of relay. A steps relay
    /// message starts only the chain of the entry channel it arrived on, so a
    /// merge over two entry channels runs once per message, over that
    /// message's source.
    ///
    /// `cells_for` and the merge's own `key_by` are evaluated on the
    /// **mapped** value, so per-source cell mode is encoded in the sum type.
    /// A source handle may carry its own transforms, which run before that
    /// source's mapping; keying is declared once, on the merge. Per-source FIFO
    /// order is preserved; nothing is guaranteed across sources — correlate in
    /// the tasklet's own state.
    ///
    /// The mappings MUST be pure: they run on live delivery and again on WAL
    /// replay, and a replay that disagreed with the live run would restore a
    /// state the live run never had. They must also be total — a mapping
    /// returns `I`, not `Result<I, _>`, so unlike an entry parser it has no
    /// error to hand the channel's retry→DLQ ladder. Do the fallible work in
    /// the tasklet, on the sum type.
    ///
    /// A panicking mapping is contained everywhere it can be: on an
    /// inter-tasklet source it is caught as the producing tasklet's panic
    /// (stream) or turned into a terminal chain error the saga compensates
    /// (steps relay). The one unguarded seam is a flow relay's entry-channel source,
    /// where the mapping runs on the wire-reader path — the same exposure the
    /// entry parser there already carries. `docs/internal/sdk/multi_input_tasklets.md`
    /// tabulates it.
    ///
    /// A source's payload must be [`Clone`]: the mapping is handed the
    /// channel's value by reference and clones it, where a plain `.into`
    /// forwards the existing `Arc`.
    ///
    /// `Tasklet::Input == I` is enforced at the `.into::<Task>()` call site by
    /// the compiler. Fewer than two sources, the same channel twice, or a
    /// source whose edge into this tasklet is already wired all fail at
    /// registration ([`TopologyIssue::MergeTooFewSources`] /
    /// [`TopologyIssue::DuplicateMergeSource`] /
    /// [`TopologyIssue::EdgeAlreadyWired`]).
    pub fn merge<I: Send + Sync + 'static>(&self) -> Merge<'_, I> {
        Merge {
            builder: self,
            sources: Vec::new(),
            keys: Vec::new(),
            _phantom: PhantomData,
        }
    }

    fn entry_channel<T: Send + Sync + 'static>(
        &self,
        name: &'static str,
        wrap: crate::channel::EntryWrapFn,
        entry_parsed: bool,
        codec: HostCodec,
    ) -> EntryStream<'_, T> {
        let mut st = self.state.borrow_mut();
        let id = st.push_channel(name, ChannelKind::Entry);
        let entry = &mut st.channels[id as usize];
        entry.wrap_input = Some(wrap);
        entry.entry_parsed = entry_parsed;
        entry.api.codec = Some(codec);
        EntryStream {
            builder: self,
            target: id,
            pending: None,
            _phantom: PhantomData,
        }
    }
}

/// The format the default codec reads and writes `T` in: bytes for
/// `Vec<u8>`, text for `String`, JSON otherwise.
pub(crate) fn codec_of<T: 'static>() -> HostCodec {
    if TypeId::of::<T>() == TypeId::of::<Vec<u8>>() {
        HostCodec::Bytes
    } else if TypeId::of::<T>() == TypeId::of::<String>() {
        HostCodec::Text
    } else {
        HostCodec::Json
    }
}

/// The default entry decode for `T`: passthrough for `Vec<u8>`, UTF-8 for
/// `String`, the SDK's default JSON codec otherwise. The bool is the "real
/// parser" flag driving the retry→DLQ classification of a failing decode.
pub(crate) fn default_entry_wrap<T: DeserializeOwned + Send + Sync + 'static>(
) -> (crate::channel::EntryWrapFn, bool) {
    if TypeId::of::<T>() == TypeId::of::<Vec<u8>>() {
        (
            Arc::new(|bytes: Vec<u8>| Ok(Arc::new(bytes) as Arc<dyn Any + Send + Sync>)),
            false,
        )
    } else if TypeId::of::<T>() == TypeId::of::<crate::Routed>() {
        (
            Arc::new(|bytes: Vec<u8>| {
                Ok(Arc::new(crate::Routed::sent(bytes)) as Arc<dyn Any + Send + Sync>)
            }),
            false,
        )
    } else if TypeId::of::<T>() == TypeId::of::<String>() {
        (
            Arc::new(|bytes: Vec<u8>| match String::from_utf8(bytes) {
                Ok(s) => Ok(Arc::new(s) as Arc<dyn Any + Send + Sync>),
                Err(e) => Err(format!("entry channel: invalid UTF-8: {}", e)),
            }),
            false,
        )
    } else {
        (
            Arc::new(|bytes: Vec<u8>| {
                serde_json::from_slice::<T>(&bytes)
                    .map(|v| Arc::new(v) as Arc<dyn Any + Send + Sync>)
                    .map_err(|e| format!("entry channel: JSON deserialization failed: {e}"))
            }),
            true,
        )
    }
}
