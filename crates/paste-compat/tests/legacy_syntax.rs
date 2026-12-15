macro_rules! define_legacy_identifier {
    ($name:ident) => {
        paste::paste! {
            struct [<$name Def>];

            impl [<$name Def>] {
                fn [<legacy _ identifier>]() -> &'static str {
                    stringify!([<$name Def>])
                }
            }
        }
    };
}

define_legacy_identifier!(TokenizerContract);

#[test]
fn maintained_macro_expands_the_legacy_tokenizer_shape() {
    assert_eq!(
        TokenizerContractDef::legacy_identifier(),
        "TokenizerContractDef"
    );
}
