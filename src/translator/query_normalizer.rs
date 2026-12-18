use std::borrow::Cow;

use super::{
    EscapeStringTranslator, IlikeTranslator, LimitTranslator, SchemaPrefixTranslator,
    UnnestTranslator,
};

/// Apply the PostgreSQL-to-SQLite normalizations shared by simple and extended
/// protocol execution. Returns the input borrowed when nothing needs changing.
pub fn normalize_query(query: &str) -> Cow<'_, str> {
    let mut result: Cow<'_, str> = Cow::Borrowed(query);

    if EscapeStringTranslator::contains_escape_string(&result) {
        result = Cow::Owned(EscapeStringTranslator::translate(&result));
    }
    if IlikeTranslator::contains_like(&result) {
        result = Cow::Owned(IlikeTranslator::normalize_like(&result));
    }
    if LimitTranslator::needs_translation(&result)
        && let Some(translated) = LimitTranslator::translate(&result)
    {
        result = Cow::Owned(translated);
    }
    if UnnestTranslator::contains_unnest(&result)
        && let Ok(translated) = UnnestTranslator::translate_unnest(&result)
        && translated != result.as_ref()
    {
        result = Cow::Owned(translated);
    }
    if result.contains("public.") || result.contains("\"public\"") {
        result = Cow::Owned(SchemaPrefixTranslator::strip_public_prefix(&result));
    }
    if let Some(translated) = super::catalog_boolean_translator::translate_catalog_boolean_predicates(&result) {
        result = Cow::Owned(translated);
    }

    result
}
