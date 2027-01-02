use crate::adapters::control::body::from_base64;

/// Makes of `input` what `handle` is given: `body` a string, each byte that is not UTF-8 as
/// U+FFFD, and neither `bodyBase64` nor `lost`. The properties of `input` are its own, as
/// `JSON.parse` made them, so none of the module's code runs here. None: V8 did not do it.
pub(crate) fn for_handle<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    input: v8::Local<'s, v8::Value>,
) -> Option<()> {
    let Ok(input) = v8::Local::<v8::Object>::try_from(input) else {
        return Some(());
    };
    let base64 = v8::String::new(scope, "bodyBase64")?;
    let lost = v8::String::new(scope, "lost")?;
    let (from, text) = if input.has_own_property(scope, base64.into())? {
        let bytes = input.get(scope, base64.into())?;
        let bytes = from_base64(&bytes.to_rust_string_lossy(scope));
        let mut text = String::with_capacity(bytes.len());
        for chunk in bytes.utf8_chunks() {
            text.push_str(chunk.valid());
            // One for each byte, as in the headers and the URL.
            text.extend(chunk.invalid().iter().map(|_| char::REPLACEMENT_CHARACTER));
        }
        (base64, v8::String::new(scope, &text)?.into())
    } else if input.has_own_property(scope, lost.into())? {
        // Already the string `handle` is to have.
        (lost, input.get(scope, lost.into())?)
    } else {
        return Some(());
    };
    // Taken out first, so that a `body` made anew stands where `lost` did: last.
    input.delete(scope, from.into())?;
    let name = v8::String::new(scope, "body")?;
    input.create_data_property(scope, name.into(), text)?;
    Some(())
}
