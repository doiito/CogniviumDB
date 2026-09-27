use crate::ValidatedInput;

pub(crate) fn centered_dot(input: ValidatedInput<'_>) -> f64 {
    let ValidatedInput {
        query,
        planes,
        bits,
    } = input;
    let plane_bytes = query.len() / 8;
    let center = -((1_u16 << bits) as f64 - 1.0) * 0.5;
    let mut dot = center * query.iter().map(|value| f64::from(*value)).sum::<f64>();
    for plane_index in 0..bits {
        let plane = &planes
            [usize::from(plane_index) * plane_bytes..usize::from(plane_index + 1) * plane_bytes];
        let mut selected = 0.0_f64;
        for (index, value) in query.iter().enumerate() {
            if plane[index / 8] & (1 << (index % 8)) != 0 {
                selected += f64::from(*value);
            }
        }
        dot += selected * f64::from(1_u32 << plane_index);
    }
    dot
}
