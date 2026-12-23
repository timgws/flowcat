// SPDX-License-Identifier: Apache-2.0
//
//! Call orchestration: assemble + run the flowcat pipeline for one call from the
//! resolved [`TopologyConfig`].
//!
//! - **Realtime:** build the realtime backend via the provider factory and run
//!   `build_s2s_task` (e.g. Gemini Live).
//! - **Cascaded:** build STT/LLM/TTS via the factory and run `build_cascaded_call`.
//!
//! ## Who resolves provider keys
//!
//! [`run_call`] is the standalone-server default: it resolves provider **API keys
//! from the environment** (never the config file or a per-call payload) via
//! [`env_spec_resolver`] — `<PROVIDER>_API_KEY`, then `FLOWCAT_<PROVIDER>_API_KEY`,
//! plus `GOOGLE_API_KEY` for Gemini and a `FISH_API_KEY` fallback for Fish Live.
//!
//! A platform with its **own** secret store / per-call provider selection calls
//! [`run_call_with`] instead and supplies a [`SpecResolver`] — a
//! `Fn(&ProviderSpec) -> Result<ProviderSpec>` that fills each leg's key (and may
//! swap provider/model/options) from wherever it likes, with **no env reads** on
//! that path. `run_call` is just `run_call_with` + [`env_spec_resolver`].

use std::sync::Arc;

use flowcat_core::observer::FrameObserver;
use flowcat_core::pipeline::{
    CascadedConfig, ContextCompactor, ContextRelayConfig, LlmCompactor, VerbatimCompactor,
};
use flowcat_core::service::LlmService;
use flowcat_core::{AgentBrain, FlowcatError, MediaTransport, SessionSource};
use flowcat_services::factory::{self, ProviderSpec};

use crate::config::TopologyConfig;

/// Resolves a call leg's final [`ProviderSpec`] (notably its `api_key`) from the
/// "bare" spec the [`TopologyConfig`] implies.
///
/// The standalone server uses [`env_spec_resolver`] (keys from the process env); an
/// embedder supplies its own — a secret-store lookup, a per-call config, etc. —
/// shared across calls behind an `Arc`. Returning a full `ProviderSpec` (not just a
/// key) lets a resolver also override provider/model/options per call.
pub type SpecResolver =
    Arc<dyn Fn(&ProviderSpec) -> Result<ProviderSpec, FlowcatError> + Send + Sync>;

/// The ordered environment-variable names checked for `provider`'s API key.
///
/// Pure (no env access) so the precedence is unit-testable: the Gemini/Google
/// family shares `GOOGLE_API_KEY`; then `<PROVIDER>_API_KEY` and
/// `FLOWCAT_<PROVIDER>_API_KEY` (upper-cased, non-alphanumerics → `_`).
pub fn key_env_var_names(provider: &str) -> Vec<String> {
    let p = provider.to_ascii_lowercase();
    let upper: String = p
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect();
    let mut names = Vec::new();
    if matches!(p.as_str(), "gemini" | "google" | "google_realtime") {
        names.push("GOOGLE_API_KEY".to_string());
    }
    names.push(format!("{upper}_API_KEY"));
    names.push(format!("FLOWCAT_{upper}_API_KEY"));
    if p == "fish-live" {
        names.push("FISH_API_KEY".into());
    }
    names
}

/// Resolve a provider's API key from the environment (empty string if unset).
pub fn key_from_env(provider: &str) -> String {
    for name in key_env_var_names(provider) {
        if let Ok(v) = std::env::var(&name) {
            if !v.trim().is_empty() {
                return v;
            }
        }
    }
    String::new()
}

/// The default [`SpecResolver`]: fill a leg's `api_key` from the environment if it's
/// empty (the config file never carries keys). A non-empty key is left untouched.
pub fn env_spec_resolver(spec: &ProviderSpec) -> Result<ProviderSpec, FlowcatError> {
    let mut s = spec.clone();
    if s.api_key.trim().is_empty() {
        s.api_key = key_from_env(&s.provider);
    }
    Ok(s)
}

/// Build an optional [`ContextRelayConfig`] from the environment — the opt-in for
/// long-call context compaction on the **standalone server** (e.g. to exercise it
/// over the WebRTC playground with no telephony setup). `FLOWCAT_CONTEXT_RELAY=1`
/// turns it on with a verbatim (no-summary) compactor — the audio→text re-base still
/// drops the expensive audio history. `FLOWCAT_CONTEXT_RELAY_SUMMARIZER=<provider>/<model>`
/// (e.g. `gemini/gemini-2.0-flash`) instead backs it with a real summarizing LLM (key
/// from the usual env, falling back to verbatim if it can't be built).
/// `FLOWCAT_CONTEXT_RELAY_MAX_TOKENS` and
/// `FLOWCAT_CONTEXT_RELAY_MAX_SESSION_SECS` tune the budget / session-age triggers
/// (the latter is handy for a quick demo: re-base after N seconds). Returns `None`
/// when the flag is unset, so the pipeline is unchanged. Realtime/S2S only — the
/// cascaded path ignores it.
pub fn context_relay_from_env() -> Option<ContextRelayConfig> {
    let enabled = std::env::var("FLOWCAT_CONTEXT_RELAY")
        .map(|v| matches!(v.trim(), "1" | "true" | "on" | "yes"))
        .unwrap_or(false);
    if !enabled {
        return None;
    }
    let compactor: Arc<dyn ContextCompactor> = match summarizer_from_env() {
        Some(llm) => {
            tracing::info!("ContextRelay: using an LLM summarizer");
            Arc::new(LlmCompactor::new(llm))
        }
        None => Arc::new(VerbatimCompactor),
    };
    let mut cfg = ContextRelayConfig::new(compactor);
    if let Some(n) = std::env::var("FLOWCAT_CONTEXT_RELAY_MAX_TOKENS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
    {
        cfg.max_context_tokens = Some(n);
    }
    if let Some(n) = std::env::var("FLOWCAT_CONTEXT_RELAY_MAX_SESSION_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
    {
        cfg.max_session_secs = Some(n);
    }
    tracing::info!(
        max_context_tokens = ?cfg.max_context_tokens,
        max_session_secs = ?cfg.max_session_secs,
        "ContextRelay enabled (FLOWCAT_CONTEXT_RELAY)"
    );
    Some(cfg)
}

/// Build the summarizer [`LlmService`] for [`context_relay_from_env`] from
/// `FLOWCAT_CONTEXT_RELAY_SUMMARIZER` (`<provider>/<model>`, or a bare model that
/// defaults to the Gemini family). `None` ⇒ no summarizer (the digest stays verbatim).
/// The key comes from the same env precedence as the call providers; a build error
/// (e.g. the provider's connector feature isn't compiled) degrades to verbatim.
fn summarizer_from_env() -> Option<Box<dyn LlmService>> {
    let raw = std::env::var("FLOWCAT_CONTEXT_RELAY_SUMMARIZER").ok()?;
    let (provider, model) = parse_summarizer_spec(&raw)?;
    let spec = ProviderSpec {
        api_key: key_from_env(&provider),
        provider,
        model,
        options: Default::default(),
    };
    match factory::llm(&spec) {
        Ok(llm) => Some(llm),
        Err(e) => {
            tracing::warn!(error = %e, "ContextRelay summarizer could not be built; using verbatim");
            None
        }
    }
}

/// Parse a `FLOWCAT_CONTEXT_RELAY_SUMMARIZER` value into `(provider, model)`:
/// `<provider>/<model>`, or a bare model that defaults to the Gemini family (most
/// deployments already hold a `GOOGLE_API_KEY` for the realtime model). Empty/blank
/// is `None`. Pure (no env) so the parsing is unit-testable.
fn parse_summarizer_spec(raw: &str) -> Option<(String, String)> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    Some(match raw.split_once('/') {
        Some((p, m)) if !p.trim().is_empty() && !m.trim().is_empty() => {
            (p.trim().to_string(), m.trim().to_string())
        }
        _ => ("gemini".to_string(), raw.to_string()),
    })
}

/// The provider specs a call runs with, after resolution — what the factory builds
/// from. Realtime is a single spec; cascaded is the STT/LLM/TTS trio.
///
/// Deliberately not `Debug`: the specs carry resolved `api_key`s, so there is no
/// derive to accidentally log a secret through.
enum ResolvedProviders {
    Realtime(ProviderSpec),
    Cascaded {
        duplex: bool,
        stt: ProviderSpec,
        llm: ProviderSpec,
        tts: ProviderSpec,
    },
}

/// Turn a [`TopologyConfig`] into the per-leg [`ProviderSpec`]s by running each leg
/// through `resolve`. Realtime starts from a **bare** spec (empty key) built from
/// the topology's provider/model/options; cascaded passes the config's specs (whose
/// keys are always empty — the file never carries them). Factored out so the
/// resolver wiring is unit-testable without a live provider connect.
fn resolve_providers<R>(
    topology: &TopologyConfig,
    resolve: R,
) -> Result<ResolvedProviders, FlowcatError>
where
    R: Fn(&ProviderSpec) -> Result<ProviderSpec, FlowcatError>,
{
    match topology {
        TopologyConfig::Realtime {
            provider,
            model,
            options,
        } => {
            let bare = ProviderSpec {
                provider: provider.clone(),
                model: model.clone(),
                api_key: String::new(),
                options: options.clone(),
            };
            Ok(ResolvedProviders::Realtime(resolve(&bare)?))
        }
        TopologyConfig::Cascaded { stt, llm, tts } => {
            let stt = resolve(stt)?;
            let duplex = match stt.options.get("duplex") {
                None => false,
                Some(serde_json::Value::Bool(enabled)) => *enabled,
                Some(_) => {
                    return Err(FlowcatError::Session(
                        "stt.options.duplex must be a boolean".into(),
                    ))
                }
            };
            if !duplex
                && stt.provider.eq_ignore_ascii_case("fish")
                && stt
                    .options
                    .get("turn_detection")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    == Some("manual")
            {
                return Err(FlowcatError::Session(
                    "Fish manual turn detection requires stt.options.duplex: true".into(),
                ));
            }
            Ok(ResolvedProviders::Cascaded {
                duplex,
                stt,
                llm: resolve(llm)?,
                tts: resolve(tts)?,
            })
        }
    }
}

/// Assemble + run one call over `transport` per the resolved [`TopologyConfig`],
/// resolving provider API keys **from the environment** ([`env_spec_resolver`]).
///
/// This is the standalone-server default; an embedder with its own secret store
/// uses [`run_call_with`] to supply a [`SpecResolver`] instead. The pipeline runs
/// to completion (returns when the call ends or errors).
pub async fn run_call<T, B, S>(
    transport: T,
    topology: &TopologyConfig,
    brain: B,
    session: S,
    run_id: i64,
    token: String,
    observers: Vec<Arc<dyn FrameObserver>>,
) -> Result<(), FlowcatError>
where
    T: MediaTransport + 'static,
    B: AgentBrain + 'static,
    S: SessionSource + 'static,
{
    run_call_with(
        transport,
        topology,
        env_spec_resolver,
        brain,
        session,
        run_id,
        token,
        context_relay_from_env(),
        observers,
    )
    .await
}

/// [`run_call`] with an embedder-supplied [`SpecResolver`]: each provider leg's
/// final [`ProviderSpec`] comes from `resolve` (a secret store, per-call config, …)
/// rather than the environment, so a platform reuses flowcat-server's orchestration
/// without adopting its env convention. **No env reads happen on this path** unless
/// `resolve` makes them itself.
#[allow(clippy::too_many_arguments)]
pub async fn run_call_with<T, B, S, R>(
    transport: T,
    topology: &TopologyConfig,
    resolve: R,
    brain: B,
    session: S,
    run_id: i64,
    token: String,
    context_relay: Option<ContextRelayConfig>,
    observers: Vec<Arc<dyn FrameObserver>>,
) -> Result<(), FlowcatError>
where
    T: MediaTransport + 'static,
    B: AgentBrain + 'static,
    S: SessionSource + 'static,
    R: Fn(&ProviderSpec) -> Result<ProviderSpec, FlowcatError>,
{
    match resolve_providers(topology, resolve)? {
        ResolvedProviders::Realtime(spec) => {
            let model = spec.model.clone();
            let realtime = factory::realtime(&spec)?;
            flowcat_core::pipeline::s2s::build_s2s_task_with_observers(
                transport,
                realtime,
                brain,
                session,
                run_id,
                token,
                model,
                context_relay,
                observers,
            )
            .await?
            .run()
            .await
        }
        ResolvedProviders::Cascaded {
            duplex,
            stt,
            llm,
            tts,
        } => {
            let (stt_svc, llm_svc, tts_svc) = factory::cascaded(&stt, &llm, &tts)?;
            let config = CascadedConfig {
                system_prompt: Some(brain.system_prompt()),
                ..Default::default()
            };
            let task = if duplex {
                use flowcat_core::audio::{MockVad, VadProcessor};

                // Match the duplex builder's input rate. Unscripted MockVad
                // applies Flowcat's volume gate and debounce to actual PCM.
                let rate = if stt_svc.streaming_mode().is_some() {
                    transport.carrier_rate()
                } else {
                    config.task_params.audio_in_sample_rate
                };
                let window = (rate / 50).max(1) as usize;
                let vad = VadProcessor::new(MockVad::new(rate, window), window);
                flowcat_core::pipeline::build_cascaded_call_duplex(
                    transport, vad, stt_svc, llm_svc, tts_svc, brain, session, run_id, token,
                    config, observers,
                )
                .await?
            } else {
                flowcat_core::pipeline::build_cascaded_call_with_observers(
                    transport, stt_svc, llm_svc, tts_svc, brain, session, run_id, token, config,
                    observers,
                )
                .await?
            };
            task.run().await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fish_live_can_share_the_asr_key_or_use_its_own() {
        assert_eq!(
            key_env_var_names("Fish-Live"),
            [
                "FISH_LIVE_API_KEY",
                "FLOWCAT_FISH_LIVE_API_KEY",
                "FISH_API_KEY"
            ]
        );
    }

    #[test]
    fn reject_manual_fish_without_duplex_after_resolution() {
        let topology = TopologyConfig::Cascaded {
            stt: cfg_spec("deepgram", "nova-3"),
            llm: cfg_spec("openai", "gpt-4o"),
            tts: cfg_spec("fish-live", "voice"),
        };
        let result = resolve_providers(&topology, |spec| {
            if spec.provider == "deepgram" {
                Ok(ProviderSpec::new("Fish").with_option("turn_detection", " manual "))
            } else {
                Ok(spec.clone())
            }
        });
        assert!(matches!(result, Err(FlowcatError::Session(msg)) if msg.contains("duplex")));
    }

    #[test]
    fn duplex_requires_explicit_boolean_opt_in() {
        let topology = |options: &str| {
            serde_yaml::from_str::<TopologyConfig>(&format!(
                r#"
mode: cascaded
stt: {{ provider: fish, options: {{ {options} }} }}
llm: {{ provider: openai }}
tts: {{ provider: fish-live }}
"#
            ))
            .unwrap()
        };
        let resolve = |opts: &str| resolve_providers(&topology(opts), |spec| Ok(spec.clone()));
        assert!(matches!(
            resolve("duplex: true, turn_detection: manual"),
            Ok(ResolvedProviders::Cascaded { duplex: true, .. })
        ));
        assert!(resolve("duplex: false, turn_detection: manual").is_err());
        assert!(resolve("duplex: 'true'").is_err());
    }

    #[test]
    fn gemini_family_checks_google_api_key_first() {
        let names = key_env_var_names("gemini");
        assert_eq!(names[0], "GOOGLE_API_KEY");
        assert!(names.contains(&"GEMINI_API_KEY".to_string()));
        assert!(names.contains(&"FLOWCAT_GEMINI_API_KEY".to_string()));

        // `google` and `google_realtime` share the alias too.
        assert_eq!(key_env_var_names("google")[0], "GOOGLE_API_KEY");
        assert_eq!(key_env_var_names("google_realtime")[0], "GOOGLE_API_KEY");
    }

    #[test]
    fn provider_name_is_upper_snake_cased() {
        let names = key_env_var_names("aws_bedrock");
        assert_eq!(
            names,
            vec!["AWS_BEDROCK_API_KEY", "FLOWCAT_AWS_BEDROCK_API_KEY"]
        );

        // Hyphens / odd chars normalize to `_`.
        assert_eq!(
            key_env_var_names("nvidia-nim"),
            vec!["NVIDIA_NIM_API_KEY", "FLOWCAT_NVIDIA_NIM_API_KEY"]
        );
    }

    #[test]
    fn non_gemini_provider_has_no_google_alias() {
        let names = key_env_var_names("deepgram");
        assert!(!names.iter().any(|n| n == "GOOGLE_API_KEY"));
        assert_eq!(names[0], "DEEPGRAM_API_KEY");
    }

    #[test]
    fn summarizer_spec_parses_provider_and_model() {
        // `<provider>/<model>` splits as written.
        assert_eq!(
            parse_summarizer_spec("openai/gpt-4o-mini"),
            Some(("openai".to_string(), "gpt-4o-mini".to_string()))
        );
        // A bare model defaults to the Gemini family.
        assert_eq!(
            parse_summarizer_spec("gemini-2.0-flash"),
            Some(("gemini".to_string(), "gemini-2.0-flash".to_string()))
        );
        // Whitespace is trimmed; blank is None.
        assert_eq!(
            parse_summarizer_spec("  gemini/flash  "),
            Some(("gemini".to_string(), "flash".to_string()))
        );
        assert_eq!(parse_summarizer_spec("   "), None);
        // A half-empty spec falls back to the bare-model (Gemini) interpretation.
        assert_eq!(
            parse_summarizer_spec("/just-a-model"),
            Some(("gemini".to_string(), "/just-a-model".to_string()))
        );
    }

    // --- Provider/spec resolution (the #21 embedder seam). ----------------------

    fn cfg_spec(provider: &str, model: &str) -> ProviderSpec {
        ProviderSpec {
            provider: provider.into(),
            model: model.into(),
            api_key: String::new(),
            options: Default::default(),
        }
    }

    #[test]
    fn env_spec_resolver_leaves_a_preset_key_untouched() {
        // A spec that already carries a key is passed through verbatim — the env is
        // never consulted (so an embedder that pre-fills keys gets no env reads).
        let spec = ProviderSpec {
            api_key: "preset-key".into(),
            ..cfg_spec("deepgram", "nova-3")
        };
        let out = env_spec_resolver(&spec).unwrap();
        assert_eq!(out.api_key, "preset-key");
        assert_eq!(out.provider, "deepgram");
    }

    #[test]
    fn resolve_providers_realtime_uses_the_supplied_resolver() {
        let topology = TopologyConfig::Realtime {
            provider: "gemini".into(),
            model: "gemini-2.0-flash".into(),
            options: Default::default(),
        };
        // A custom resolver standing in for an embedder secret store — no env reads.
        let resolved = resolve_providers(&topology, |spec: &ProviderSpec| {
            assert!(spec.api_key.is_empty(), "realtime starts from a bare spec");
            Ok(ProviderSpec {
                api_key: "from-store".into(),
                ..spec.clone()
            })
        })
        .unwrap();
        match resolved {
            ResolvedProviders::Realtime(spec) => {
                assert_eq!(spec.provider, "gemini");
                assert_eq!(spec.model, "gemini-2.0-flash");
                assert_eq!(spec.api_key, "from-store");
            }
            _ => panic!("expected realtime"),
        }
    }

    #[test]
    fn resolve_providers_cascaded_resolves_every_leg() {
        let topology = TopologyConfig::Cascaded {
            stt: cfg_spec("deepgram", "nova-3"),
            llm: cfg_spec("openai", "gpt-4o"),
            tts: cfg_spec("cartesia", "voice-xyz"),
        };
        // Resolver keys each leg from its provider name (embedder-owned, no env).
        let resolved = resolve_providers(&topology, |spec: &ProviderSpec| {
            Ok(ProviderSpec {
                api_key: format!("{}-key", spec.provider),
                ..spec.clone()
            })
        })
        .unwrap();
        match resolved {
            ResolvedProviders::Cascaded {
                duplex,
                stt,
                llm,
                tts,
            } => {
                assert!(!duplex);
                assert_eq!(stt.api_key, "deepgram-key");
                assert_eq!(llm.api_key, "openai-key");
                assert_eq!(tts.api_key, "cartesia-key");
            }
            _ => panic!("expected cascaded"),
        }
    }

    #[test]
    fn resolve_providers_propagates_a_resolver_error() {
        let topology = TopologyConfig::Cascaded {
            stt: cfg_spec("deepgram", "nova-3"),
            llm: cfg_spec("openai", "gpt-4o"),
            tts: cfg_spec("cartesia", "voice-xyz"),
        };
        // A resolver that fails for one leg (e.g. a missing secret) aborts cleanly.
        // (Matched out rather than `unwrap_err`'d so `ResolvedProviders` need not be
        // `Debug` — it carries resolved api keys.)
        let result = resolve_providers(&topology, |spec: &ProviderSpec| {
            if spec.provider == "openai" {
                Err(FlowcatError::Other("no secret for openai".into()))
            } else {
                Ok(spec.clone())
            }
        });
        let err = match result {
            Err(e) => e,
            Ok(_) => panic!("expected the resolver error to propagate"),
        };
        assert!(err.to_string().contains("no secret for openai"));
    }
}
