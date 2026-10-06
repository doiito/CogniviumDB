use cognivium_common::Result;
use fastembed::TokenizerFiles;
use serde_json::Value;
use tokenizers::{AddedToken, PaddingParams, PaddingStrategy, Tokenizer, TruncationParams};

use crate::adapter_error;

pub(crate) fn load(files: TokenizerFiles, maximum_tokens: usize) -> Result<Tokenizer> {
    let config: Value = serde_json::from_slice(&files.config_file).map_err(|_| invalid())?;
    let limits: Value =
        serde_json::from_slice(&files.tokenizer_config_file).map_err(|_| invalid())?;
    let specials: Value =
        serde_json::from_slice(&files.special_tokens_map_file).map_err(|_| invalid())?;
    let mut tokenizer = Tokenizer::from_bytes(files.tokenizer_file).map_err(|_| invalid())?;
    let maximum = limits["model_max_length"]
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .ok_or_else(invalid)?;
    let maximum = maximum.min(maximum_tokens);
    if maximum == 0 {
        return Err(invalid());
    }
    let pad = text(&limits["pad_token"])?;
    let id = tokenizer.token_to_id(pad).ok_or_else(invalid)?;
    if !config["pad_token_id"].is_null() && config["pad_token_id"].as_u64() != Some(u64::from(id)) {
        return Err(invalid());
    }
    for value in specials.as_object().ok_or_else(invalid)?.values() {
        let content = text(value)?;
        if content.is_empty() || tokenizer.token_to_id(content).is_none() {
            return Err(invalid());
        }
        let token = if value.is_string() {
            AddedToken::from(content, true)
        } else {
            let flag = |name| value[name].as_bool().ok_or_else(invalid);
            AddedToken::from(content, true)
                .single_word(flag("single_word")?)
                .lstrip(flag("lstrip")?)
                .rstrip(flag("rstrip")?)
                .normalized(flag("normalized")?)
        };
        tokenizer
            .add_special_tokens([token])
            .map_err(|_| invalid())?;
    }
    tokenizer.with_padding(Some(PaddingParams {
        strategy: PaddingStrategy::BatchLongest,
        pad_token: pad.to_owned(),
        pad_id: id,
        ..Default::default()
    }));
    tokenizer
        .with_truncation(Some(TruncationParams {
            max_length: maximum,
            ..Default::default()
        }))
        .map_err(|_| invalid())?;
    Ok(tokenizer)
}

fn text(value: &Value) -> Result<&str> {
    value
        .as_str()
        .or_else(|| value.get("content").and_then(Value::as_str))
        .ok_or_else(invalid)
}

fn invalid() -> cognivium_common::StableError {
    adapter_error("SPLADE tokenizer configuration is invalid")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files() -> TokenizerFiles {
        let model = tokenizers::models::wordlevel::WordLevel::builder()
            .vocab(
                [
                    ("[PAD]".to_owned(), 0),
                    ("[UNK]".to_owned(), 1),
                    ("car".to_owned(), 2),
                ]
                .into_iter()
                .collect(),
            )
            .unk_token("[UNK]".to_owned())
            .build()
            .unwrap();
        TokenizerFiles {
            tokenizer_file: Tokenizer::new(model).to_string(false).unwrap().into_bytes(),
            config_file: br#"{"pad_token_id":0}"#.to_vec(),
            tokenizer_config_file: br#"{"model_max_length":512,"pad_token":"[PAD]"}"#.to_vec(),
            special_tokens_map_file: br#"{"unk_token":"[UNK]","pad_token":"[PAD]"}"#.to_vec(),
        }
    }

    #[test]
    fn tokenizer_clamps_length_and_preserves_the_declared_vocabulary() {
        let tokenizer = load(files(), 128).unwrap();
        assert_eq!(tokenizer.get_truncation().unwrap().max_length, 128);
        assert_eq!(tokenizer.get_padding().unwrap().pad_id, 0);
        assert_eq!(tokenizer.get_vocab_size(true), 3);
        assert_eq!(tokenizer.encode("car", false).unwrap().get_ids(), &[2]);
        assert!(load(files(), 0).is_err());
    }

    #[test]
    fn malformed_auxiliary_contracts_are_rejected_without_echoing_values() {
        for (field, value) in [
            (0, br#"{"pad_token_id":1}"#.as_slice()),
            (
                1,
                br#"{"model_max_length":0,"pad_token":"[PAD]"}"#.as_slice(),
            ),
            (
                1,
                br#"{"model_max_length":512,"pad_token":"secret-missing"}"#.as_slice(),
            ),
            (2, br#"{"unk_token":{"content":"[UNK]"}}"#.as_slice()),
            (2, br#"{"unk_token":123}"#.as_slice()),
        ] {
            let mut files = files();
            match field {
                0 => files.config_file = value.to_vec(),
                1 => files.tokenizer_config_file = value.to_vec(),
                _ => files.special_tokens_map_file = value.to_vec(),
            }
            let error = load(files, 128).unwrap_err();
            assert_eq!(error.code, "SPARSE_RUNTIME");
            assert_eq!(error.message, "SPLADE tokenizer configuration is invalid");
        }
    }
}
