use cognivium_common::Result;
use cognivium_learned_sparse_model::OnnxSparseContract;
use ort::value::{TensorElementType, ValueType};

use crate::adapter_error;

pub(crate) fn validate<'a>(
    contract: &OnnxSparseContract,
    vocabulary: u32,
    inputs: impl IntoIterator<Item = (&'a str, &'a ValueType)>,
    outputs: impl IntoIterator<Item = (&'a str, &'a ValueType)>,
    opset: Option<u32>,
) -> Result<()> {
    let expected = [
        Some(contract.input_ids.as_str()),
        Some(contract.attention_mask.as_str()),
        contract.token_type_ids.as_deref(),
    ];
    let mut seen = [false; 3];
    for (name, dtype) in inputs {
        let index = expected
            .iter()
            .position(|expected| *expected == Some(name))
            .ok_or_else(|| adapter_error("SPLADE model has an undeclared input"))?;
        if seen[index] {
            return Err(adapter_error("SPLADE model input is duplicated"));
        }
        seen[index] = true;
        tensor(dtype, TensorElementType::Int64, &[-1, -1])?;
    }
    if expected
        .iter()
        .enumerate()
        .any(|(index, name)| name.is_some() != seen[index])
    {
        return Err(adapter_error("SPLADE model input is missing"));
    }
    let mut found = false;
    for (name, dtype) in outputs {
        if name == contract.output {
            if found {
                return Err(adapter_error("SPLADE model output is duplicated"));
            }
            tensor(
                dtype,
                TensorElementType::Float32,
                &[-1, -1, i64::from(vocabulary)],
            )?;
            found = true;
        }
    }
    if !found {
        return Err(adapter_error("SPLADE declared output is missing"));
    }
    if !opset.is_some_and(|value| {
        (u32::from(contract.minimum_opset)..=u32::from(contract.maximum_opset)).contains(&value)
    }) {
        return Err(adapter_error(
            "SPLADE model opset does not match its contract",
        ));
    }
    Ok(())
}

fn tensor(dtype: &ValueType, element: TensorElementType, dimensions: &[i64]) -> Result<()> {
    match dtype {
        ValueType::Tensor { ty, shape, .. } if *ty == element && shape.as_ref() == dimensions => {
            Ok(())
        }
        _ => Err(adapter_error(
            "SPLADE model tensor type or shape does not match its contract",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ort::value::{Shape, SymbolicDimensions};

    fn dtype(ty: TensorElementType, shape: &[i64]) -> ValueType {
        ValueType::Tensor {
            ty,
            shape: Shape::new(shape.iter().copied()),
            dimension_symbols: SymbolicDimensions::new(vec![String::new(); shape.len()]),
        }
    }

    #[test]
    fn tensor_name_shape_type_vocabulary_and_opset_are_checked_without_a_runtime() {
        let contract = OnnxSparseContract {
            input_ids: "input_ids".into(),
            attention_mask: "attention_mask".into(),
            token_type_ids: None,
            output: "logits".into(),
            output_rank: 3,
            minimum_opset: 11,
            maximum_opset: 11,
        };
        let input = dtype(TensorElementType::Int64, &[-1, -1]);
        let output = dtype(TensorElementType::Float32, &[-1, -1, 30522]);
        let inputs = [("input_ids", &input), ("attention_mask", &input)];
        validate(&contract, 30522, inputs, [("logits", &output)], Some(11)).unwrap();
        for opset in [None, Some(10), Some(12)] {
            assert!(validate(&contract, 30522, inputs, [("logits", &output)], opset).is_err());
        }
        for wrong in [
            dtype(TensorElementType::Int64, &[-1, -1, 30522]),
            dtype(TensorElementType::Float32, &[-1, 30522]),
            dtype(TensorElementType::Float32, &[-1, -1, 4]),
            dtype(TensorElementType::Float32, &[1, -1, 30522]),
        ] {
            assert!(validate(&contract, 30522, inputs, [("logits", &wrong)], Some(11)).is_err());
        }
        assert!(validate(&contract, 30522, inputs, [("unknown", &output)], Some(11)).is_err());
        assert!(
            validate(
                &contract,
                30522,
                [("input_ids", &input)],
                [("logits", &output)],
                Some(11)
            )
            .is_err()
        );
        assert!(
            validate(
                &contract,
                30522,
                [("unknown", &input), ("attention_mask", &input)],
                [("logits", &output)],
                Some(11)
            )
            .is_err()
        );
        assert!(
            validate(
                &contract,
                30522,
                [("input_ids", &input), ("input_ids", &input)],
                [("logits", &output)],
                Some(11)
            )
            .is_err()
        );
        assert!(
            validate(
                &contract,
                30522,
                [("input_ids", &output), ("attention_mask", &input)],
                [("logits", &output)],
                Some(11)
            )
            .is_err()
        );
    }
}
