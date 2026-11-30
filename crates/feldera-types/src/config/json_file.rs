use super::{PipelineConfig, ignored::ignored_settings};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::borrow::Cow;

/// Read the server configuration and report unknown settings. The compiler
/// circuit has its own JSON nesting budget, just as when the engine loads the
/// artifact directly. Configuration diagnostics need only inspect its envelope.
pub fn parse_pipeline_config(input: &str) -> serde_json::Result<(PipelineConfig, Vec<String>)> {
    #[derive(Deserialize)]
    struct Envelope<'a> {
        #[serde(borrow)]
        program_ir: Option<Program<'a>>,
    }
    #[derive(Deserialize)]
    struct Program<'a> {
        #[serde(borrow)]
        circuit_ir: Option<&'a RawValue>,
    }

    let envelope: Envelope = serde_json::from_str(input)?;
    let circuit = envelope.program_ir.and_then(|ir| ir.circuit_ir);
    let settings = match circuit {
        Some(circuit) => {
            // RawValue borrows this exact token from input, even if an equal
            // value occurs elsewhere. Keep all other fields and duplicate keys.
            let raw = circuit.get();
            let start = raw.as_ptr() as usize - input.as_ptr() as usize;
            let mut settings = String::with_capacity(input.len() - raw.len() + 4);
            settings.push_str(&input[..start]);
            settings.push_str("null");
            settings.push_str(&input[start + raw.len()..]);
            Cow::Owned(settings)
        }
        None => Cow::Borrowed(input),
    };
    let mut config: PipelineConfig = serde_json::from_str(&settings)?;
    let ignored = serde_json::from_str(&settings)
        .map(|value| ignored_settings::<PipelineConfig>(&value))
        .unwrap_or_default();
    if let Some(circuit) = circuit {
        config
            .program_ir
            .as_mut()
            .expect("captured program_ir")
            .circuit_ir = Some(serde_json::from_str(circuit.get())?);
    }
    Ok((config, ignored))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_detach_the_circuit_from_the_declared_program() {
        let input = r#"{"program_ir":{"mir":{},"program_schema":{"node":42},"circuit_ir":{"node":42}}}"#;
        let (config, ignored) = parse_pipeline_config(input).unwrap();
        assert_eq!(config, serde_json::from_str(input).unwrap());
        assert!(ignored.is_empty());
        let duplicate = input.replace(r#""circuit_ir":"#, r#""circuit_ir":null,"circuit_ir":"#);
        assert!(parse_pipeline_config(&duplicate).is_err());
    }

    #[test]
    fn embedded_circuit_keeps_its_standalone_depth_budget() {
        let circuit = format!("{}0{}", "[".repeat(127), "]".repeat(127));
        let input = format!(
            r#"{{"workers":2,"typo":42,"program_ir":{{"mir":{{}},"program_schema":{{}},"circuit_ir":{circuit}}}}}"#
        );
        assert!(serde_json::from_str::<PipelineConfig>(&input).is_err());
        let (config, ignored) = parse_pipeline_config(&input).unwrap();
        assert_eq!(config.global.workers, 2);
        assert_eq!(ignored, ["typo"]);
        assert_eq!(
            config.program_ir.unwrap().circuit_ir.unwrap().to_string(),
            circuit
        );
        assert!(parse_pipeline_config(&input.replace(&circuit, &format!("[{circuit}]"))).is_err());
    }
}
