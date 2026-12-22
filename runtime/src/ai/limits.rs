#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Limits {
    pub context_window: Option<u32>,
    pub max_tokens: Option<u32>,
}

impl Limits {
    pub fn parse(context: Option<&str>, output: Option<&str>) -> Result<Self, String> {
        fn count(value: Option<&str>, name: &str) -> Result<Option<u32>, String> {
            value
                .map(|value| {
                    value
                        .parse::<u32>()
                        .ok()
                        .filter(|value| *value > 0)
                        .ok_or_else(|| format!("{name} must be a positive integer token count"))
                })
                .transpose()
        }
        let limits = Self {
            context_window: count(context, "OXV0_CONTEXT_WINDOW")?,
            max_tokens: count(output, "OXV0_MAX_TOKENS")?,
        };
        if let (Some(context), Some(output)) = (limits.context_window, limits.max_tokens) {
            if output > context {
                return Err("OXV0_MAX_TOKENS exceeds OXV0_CONTEXT_WINDOW".into());
            }
        }
        Ok(limits)
    }

    pub fn output(self, requested: Option<u32>, fallback: Option<u32>) -> Option<u32> {
        let cap = self.max_tokens.or(fallback);
        let output = match (requested, cap) {
            (Some(requested), Some(cap)) => Some(requested.min(cap)),
            (requested, cap) => requested.or(cap),
        };
        output.map(|output| {
            self.context_window
                .map_or(output, |context| output.min(context))
        })
    }
}

