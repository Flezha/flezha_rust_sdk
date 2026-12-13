#[cfg(any(test, feature = "testing"))]
use std::cell::RefCell;

use flz_core::effect_result;

use super::{Ctx, PartRoute, Phase, Tasklet, TaskletError};

/// The harness's effect results: kept by identity with their names on the live pass, served on
/// the replay pass, where a function run lands in `ran` and one never asked for stays in `kept`.
#[cfg(any(test, feature = "testing"))]
#[derive(Default)]
pub(crate) struct HarnessEffects {
    pub(crate) kept: std::collections::HashMap<String, (String, Vec<u8>)>,
    pub(crate) replaying: bool,
    pub(crate) ran: Vec<String>,
}

/// An effect's result as JSON.
fn encode<T: serde::Serialize, E: From<TaskletError>>(name: &str, value: &T) -> Result<Vec<u8>, E> {
    serde_json::to_vec(value).map_err(|e| {
        TaskletError::NonRetryable(format!("effect `{name}`: the result does not encode: {e}"))
            .into()
    })
}

/// A kept effect result read back from JSON.
fn decode<T: serde::de::DeserializeOwned, E: From<TaskletError>>(
    name: &str,
    bytes: &[u8],
) -> Result<T, E> {
    serde_json::from_slice(bytes).map_err(|e| {
        TaskletError::NonRetryable(format!(
            "effect `{name}`: the kept result does not decode: {e}"
        ))
        .into()
    })
}

/// The harness's kept result for `identity`: read on the live pass, taken on
/// the replay pass.
#[cfg(any(test, feature = "testing"))]
fn harness_served(effects: &RefCell<HarnessEffects>, identity: &str) -> Option<Vec<u8>> {
    let mut effects = effects.borrow_mut();
    let served = match effects.replaying {
        true => effects.kept.remove(identity),
        false => effects.kept.get(identity).cloned(),
    };
    served.map(|(_, kept)| kept)
}

/// Keep a result in the harness on the live pass; on the replay pass, name
/// the function that ran.
#[cfg(any(test, feature = "testing"))]
fn harness_keep(
    effects: &RefCell<HarnessEffects>,
    name: &str,
    identity: String,
    bytes: Vec<u8>,
) -> Result<(), TaskletError> {
    effect_result::fits(name, &bytes).map_err(TaskletError::Effect)?;
    let mut effects = effects.borrow_mut();
    if effects.replaying {
        effects.ran.push(name.to_string());
    } else {
        effects.kept.insert(identity, (name.to_string(), bytes));
    }
    Ok(())
}

/// A begun call: the result kept for it, or the identity its run's result is
/// kept under (empty when nothing is kept) with what the run needs.
enum Begun<R> {
    Kept(Vec<u8>),
    Run(String, R),
}

impl<'a, S: Tasklet> Ctx<'a, S> {
    /// Keep this invocation's effect results in the testing harness.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn with_harness_effects(mut self, effects: &'a RefCell<HarnessEffects>) -> Self {
        self.harness_effects = Some(effects);
        self
    }

    /// Run `f`, a call to anything outside the instance (a model, a tool, a
    /// service), and keep its result: when this invocation runs again (a crash
    /// re-run, a replay, a wake, a move), the call returns the kept result and
    /// `f` does not run. The result is kept, synced on the controller, before
    /// this returns; a crash between `f` finishing and that point runs `f`
    /// again, so give the outside service [`Self::stable_id`] as an idempotency
    /// key where it takes one.
    ///
    /// `name` names the call: a non-empty string of at most 255 bytes, counted
    /// per invocation, so a call of another name added before this one leaves
    /// its kept result where it was. One made from `f` is refused; run calls
    /// side by side with [`Self::effects`]. The result is encoded as JSON
    /// (`T: Serialize + DeserializeOwned`). An invocation that took no
    /// input-log offset (local mode, a relay with no input log) runs `f` each
    /// time and keeps nothing.
    ///
    /// `f`'s own error is returned unchanged and nothing is kept. The call
    /// fails with `effect.bad_name`, `effect.nested` when `f` calls `effect`
    /// itself or `name` ran beside another call, `effect.too_large` over
    /// `FLEZHA_EFFECT_MAX_BYTES`, and `effect.not_recorded` (retryable) when
    /// the controller did not keep the result.
    pub fn effect<T, E>(&self, name: &str, f: impl FnOnce() -> Result<T, E>) -> Result<T, E>
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
        E: From<TaskletError>,
    {
        self.check_call(name)?;
        match self.begin(name, f) {
            Begun::Kept(kept) => decode(name, &kept),
            Begun::Run(identity, f) => {
                self.in_effect.set(true);
                let value = f();
                self.in_effect.set(false);
                self.keep(name, identity, value?)
            }
        }
    }

    /// Count the calls of `name` this invocation made up to `next`.
    fn counted(&self, name: &str, next: u32) {
        let mut ordinals = self.effect_ordinals.borrow_mut();
        match ordinals.iter_mut().find(|(counted, _)| counted == name) {
            Some((_, counted)) => *counted = next,
            None => ordinals.push((name.to_string(), next)),
        }
    }

    /// Resolve the next call of `name`, whose run needs `run`.
    fn begin<R>(&self, name: &str, run: R) -> Begun<R> {
        let origin = self.effect_origin();
        if origin.offset.is_none() {
            return Begun::Run(String::new(), run);
        }
        let ordinal = self
            .effect_ordinals
            .borrow()
            .iter()
            .find(|(counted, _)| counted == name)
            .map_or(0, |(_, next)| *next);
        #[cfg(any(test, feature = "testing"))]
        if let Some(effects) = self.harness_effects {
            let identity = origin.effect_identity(self.phase, name, ordinal);
            self.counted(name, ordinal + 1);
            return match harness_served(effects, &identity) {
                Some(kept) => Begun::Kept(kept),
                None => Begun::Run(identity, run),
            };
        }
        let attempt = match &self.part {
            PartRoute::Item(source) => source.attempt,
            _ => 1,
        };
        let resolved = effect_result::resolve(origin, self.phase, name, ordinal, attempt);
        self.counted(name, resolved.ordinal + 1);
        match resolved.kept {
            Some(kept) => Begun::Kept(kept),
            None => Begun::Run(resolved.identity, run),
        }
    }

    /// Keep `value`, the result of a call of `name` begun under `identity`,
    /// and answer the result kept for the call. On the harness's replay pass a
    /// function that ran is named instead.
    fn keep<T, E>(&self, name: &str, identity: String, value: T) -> Result<T, E>
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
        E: From<TaskletError>,
    {
        if identity.is_empty() {
            return Ok(value);
        }
        let bytes = encode(name, &value)?;
        #[cfg(any(test, feature = "testing"))]
        if let Some(effects) = self.harness_effects {
            harness_keep(effects, name, identity, bytes)?;
            return Ok(value);
        }
        match effect_result::keep(self.effect_origin(), name, identity, bytes) {
            Ok(None) => Ok(value),
            Ok(Some(first)) => decode(name, &first),
            Err(refusal) => Err(TaskletError::Effect(refusal).into()),
        }
    }
    /// Where this invocation's calls are kept.
    fn effect_origin(&self) -> flz_core::origin::InvocationOrigin<'_> {
        flz_core::origin::InvocationOrigin {
            cell_identity: self.cell_identity,
            offset: match (self.phase, &self.part) {
                (Phase::Compensate, _) => self.undo_offset,
                (Phase::Run, PartRoute::Item(source)) => self
                    .offset
                    .or_else(|| flz_core::steps::pass_offset(source.slot)),
                (Phase::Run, _) => self.offset,
            },
        }
    }

    /// Run `calls` side by side, each as [`Self::effect`] runs one, and answer
    /// their results in list order. Each call is resolved in list order, so a
    /// re-run gives it the same identity whatever order the calls finish in;
    /// the functions with no kept result run on threads of their own, and each
    /// result is kept as soon as its function returns. Each name may be used
    /// once in this invocation when the list holds more than one call: a later
    /// call of it is refused with `effect.nested`. The first error in list
    /// order is returned once every call has ended.
    pub fn effects<N, T, E, F>(&self, calls: impl IntoIterator<Item = (N, F)>) -> Result<Vec<T>, E>
    where
        N: AsRef<str>,
        T: serde::Serialize + serde::de::DeserializeOwned + Send,
        E: From<TaskletError> + Send,
        F: FnOnce() -> Result<T, E> + Send,
    {
        let calls: Vec<(N, F)> = calls.into_iter().collect();
        // Marked as they are checked, so a name twice in the list is refused.
        for (name, _) in &calls {
            self.check_call(name.as_ref())?;
            if calls.len() > 1 {
                self.beside.borrow_mut().push(name.as_ref().to_string());
            }
        }
        let mut answers: Vec<Option<Result<T, E>>> = calls.iter().map(|_| None).collect();
        let mut running: Vec<Option<(N, String)>> = calls.iter().map(|_| None).collect();
        // A function's panic resumes here when the scope ends.
        std::thread::scope(|scope| {
            let (done, finished) = std::sync::mpsc::channel();
            for (at, (name, f)) in calls.into_iter().enumerate() {
                match self.begin(name.as_ref(), f) {
                    Begun::Kept(kept) => answers[at] = Some(decode(name.as_ref(), &kept)),
                    Begun::Run(identity, f) => {
                        let done = done.clone();
                        scope.spawn(move || done.send((at, f())));
                        running[at] = Some((name, identity));
                    }
                }
            }
            drop(done);
            for (at, value) in finished {
                let Some((name, identity)) = running[at].take() else {
                    continue;
                };
                answers[at] =
                    Some(value.and_then(|value| self.keep(name.as_ref(), identity, value)));
            }
        });
        let mut failed = None;
        let answers = answers
            .into_iter()
            .flatten()
            .filter_map(|answer| answer.map_err(|error| failed.get_or_insert(error)).ok())
            .collect();
        failed.map_or(Ok(answers), Err)
    }

    /// Refuse a call of `name` that is malformed, made from another call's
    /// function, or of a name that ran beside another call.
    fn check_call<E: From<TaskletError>>(&self, name: &str) -> Result<(), E> {
        effect_result::check_name(name).map_err(TaskletError::Effect)?;
        if self.in_effect.get() || self.beside.borrow().iter().any(|marked| marked == name) {
            return Err(TaskletError::Effect(effect_result::nested(name)).into());
        }
        Ok(())
    }
}
