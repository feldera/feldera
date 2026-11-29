//! Collect binding diagnostics in source order until the next compiler error check.

use crate::{CompilerDiagnostic, Failure, unsupported};
use feldera_sql_rel_model::{
    diagnostics::{FrontendWarning, WarningPolicy},
    source::Origin,
};

pub(super) struct StatementDiagnostics {
    context: Origin,
    messages: Vec<(FrontendWarning, bool)>,
}

impl StatementDiagnostics {
    pub(super) fn new(context: Origin) -> Self {
        Self {
            context,
            messages: Vec::new(),
        }
    }

    pub(super) fn push(&mut self, category: &str, message: String, range: Origin, warning: bool) {
        self.messages.push((
            FrontendWarning {
                context: self.context.clone(),
                range,
                category: category.into(),
                message,
                continuation: false,
            },
            warning,
        ));
    }

    pub(super) fn warning(&mut self, warning: FrontendWarning) {
        self.messages.push((warning, true));
    }

    pub(super) fn has_errors(&self, policy: &WarningPolicy) -> bool {
        self.messages
            .iter()
            .any(|(m, warning)| !warning || policy.promotes() && !policy.suppresses(&m.category))
    }

    pub(super) fn failure(&self, source: &str, terminal: &str) -> Failure {
        let mut diagnostics = match self.render(source) {
            Ok(messages) => messages,
            Err(failure) => return failure,
        };
        match CompilerDiagnostic::at(
            Default::default(),
            &[],
            false,
            "Compilation error",
            terminal,
        ) {
            Ok(message) => diagnostics.push(message),
            Err(error) => return unsupported(error),
        }
        let mut diagnostics = diagnostics.into_iter();
        let first = diagnostics.next().expect("table validation error");
        Failure {
            category: "type_error",
            message: first.message.clone(),
            compiler_diagnostic: Some(Box::new(first)),
            related_diagnostics: diagnostics.collect(),
            ..unsupported(terminal)
        }
    }

    fn render(&self, source: &str) -> Result<Vec<CompilerDiagnostic>, Failure> {
        let lines: Vec<_> = feldera_sql_source::source_lines(source).collect();
        self.messages
            .iter()
            .map(|(m, warning)| crate::schema::render_warning(m, &lines, *warning))
            .collect()
    }

    pub(super) fn before_failure(&self, source: &str, mut failure: Failure) -> Failure {
        if self.messages.is_empty() || failure.compiler_diagnostic.is_none() {
            return failure;
        }
        let mut prior = match self.render(source) {
            Ok(messages) => messages.into_iter(),
            Err(error) => return error,
        };
        if let Some(first) = prior.next() {
            let previous = failure.compiler_diagnostic.replace(Box::new(first));
            failure.related_diagnostics = prior
                .chain(previous.map(|d| *d))
                .chain(failure.related_diagnostics)
                .collect();
        }
        failure
    }

    pub(super) fn warnings(self) -> Vec<FrontendWarning> {
        self.messages
            .into_iter()
            .map(|(m, warning)| {
                debug_assert!(warning);
                m
            })
            .collect()
    }
}
