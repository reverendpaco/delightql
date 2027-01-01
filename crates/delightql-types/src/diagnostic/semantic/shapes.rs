// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The smaller semantic families: constraints, forms, and shapes.

use super::Semantic;
use crate::diagnostic::{DelightQLError, Taxon};

/// `semantic/constraint/…` — its own path is an emitted identity.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Constraint))]
pub enum Constraint {
    /// The general validation refusal: a rule of the language refused the
    /// composition and no member names it more precisely. The message
    /// states the rule.
    #[leaf("", class = Syntax, summary = "A compilation-time rule of the language was violated.")]
    #[error("Validation error: {message}")]
    General { message: String },

    /// THE WRITTEN NAME IS THE NAMING. A slot binds by POSITION: a bare name
    /// binds a fresh column, a qualified one reuses an existing value, and
    /// a term constrains the column and is consumed. None of them publishes
    /// a name for `as` to change. Rename where names are published — in a
    /// projection: `f(…) |> (col as name)`.
    #[leaf("positional_alias", class = Syntax, summary = "An `as` alias stood in a positional slot.")]
    #[error("Validation error: {message}")]
    PositionalAlias { message: String },

    /// A pattern, range or glob that addresses no column of its input:
    /// an empty match is a mistake wherever it is written.
    #[leaf("selector_empty", class = Syntax, summary = "A selector addressed no column.")]
    #[error("Validation error: {message}")]
    SelectorEmpty { message: String },

    /// A pivot's keys, values, or column set are not what the pivot
    /// operation requires.
    #[leaf("pivot", class = Syntax, summary = "A pivot is ill-formed.")]
    #[error("Validation error: {message}")]
    Pivot { message: String },

    /// A join spelling the language does not admit here: an outer join
    /// without a condition, a full outer join where the target has none, a
    /// join whose sides cannot be told apart.
    #[leaf("join", class = Syntax, summary = "A join is not admitted as written.")]
    #[error("Validation error: {message}")]
    Join { message: String },

    /// A form stood in a context the language does not admit it in.
    #[leaf("context", class = Syntax, summary = "A form stood in a context it is not admitted in.")]
    #[error("Validation error: {message}")]
    Context { message: String },

    /// A form the language admits that the compiler does not support on
    /// the road this statement took.
    #[leaf("unsupported", class = Syntax, summary = "A form the compiler does not support here.")]
    #[error("Validation error: {message}")]
    Unsupported { message: String },

    /// An aggregate call stood beside plain columns with no grouping
    /// stated, and the language does not aggregate implicitly.
    #[leaf("implicit_aggregation", class = Syntax, summary = "An aggregate stood beside ungrouped columns.")]
    #[error("Validation error: {message}")]
    ImplicitAggregation { message: String },

    /// An ordinary aggregate stood where the value it reduces is already one
    /// row of a reduction: inside another aggregate's argument, or inside the
    /// row a collecting record or tuple gathers. A reduction of a reduction
    /// needs a relation boundary between the two, written as a stage.
    #[leaf("nested_reduction", class = Syntax, summary = "An aggregate stood inside another reduction without a relation boundary.")]
    #[error("Validation error: {message}")]
    NestedReduction { message: String },

    /// On a target that gives a column one type, the cells that stand at
    /// one position of a correlated anonymous table must already share
    /// one type: the target would otherwise convert them to a common type
    /// and could change a value (a BIGINT beside a DOUBLE comes back as a
    /// rounded DOUBLE). A cell's type is known from its literal spelling,
    /// the declared type of the column it reads, or an explicit
    /// `cast:(x, ::type)`; cast every cell of the position to one type, or
    /// split the table so each position holds one type. SQLite types the
    /// value rather than the column and never refuses here.
    #[leaf("target_typing", class = Syntax, summary = "Cells at one position of a correlated anonymous table would be converted to one type by the target.")]
    #[error("Validation error: {message}")]
    TargetTyping { message: String },

    /// The construction requires a guarantee the target has no spelling
    /// for — a binding evaluated once and read at every spend, which a
    /// closed configured rule value and the occurrence stage of a
    /// correlated interior both require. The target is named; on one that
    /// spells the guarantee the same query is admitted.
    #[leaf("target_capability", class = Syntax, summary = "The target cannot spell a guarantee the construction requires.")]
    #[error("Validation error: {message}")]
    TargetCapability { message: String },
}

/// `semantic/limitation/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Limitation))]
pub enum Limitation {
    /// A document path can yield an ordinary atom, a record, or a tuple on
    /// different rows.  After that value crosses a SQL relation boundary,
    /// supported targets do not all retain the per-value kind needed to tell
    /// a structured value from genuine JSON-looking text.  Until DelightQL
    /// carries that evidence with each value, a structural consumer must act
    /// before the boundary or the original document must cross instead.
    #[leaf(
        "dynamic_structured_continuity",
        class = Syntax,
        summary = "A dynamic document value crossed a boundary without the evidence needed for structural use."
    )]
    #[error("Not implemented: {message}")]
    DynamicStructuredContinuity { message: String },
}

/// `semantic/identifier/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Identifier))]
pub enum Identifier {
    /// Exact `_` is reserved deixis: it points at the one unnamed pipe stage
    /// in reference position and disregards a slot in binding position. It
    /// is never an authored identifier or alias, and stropping is spelling —
    /// `` `_` `` does not release the reservation. Longer underscore
    /// spellings such as `__` and `_fn` are ordinary names.
    #[leaf("deixis", class = Syntax, summary = "Exact `_` written as an authored name.")]
    #[error("Validation error: {message}")]
    Deixis { message: String },
}

/// `semantic/anon/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Anon))]
pub enum Anon {
    /// A sparse row supplies more or fewer values than the header names.
    #[leaf("sparse_arity", class = Syntax, summary = "A sparse row's width disagrees with the header.")]
    #[error("Validation error: {message}")]
    SparseArity { message: String },

    /// A sparse row fills one position twice.
    #[leaf("sparse_duplicate", class = Syntax, summary = "A sparse row fills a position twice.")]
    #[error("Validation error: {message}")]
    SparseDuplicate { message: String },

    /// A sparse fill names a position the header does not declare.
    #[leaf("sparse_fill_position", class = Syntax, summary = "A sparse fill names an undeclared position.")]
    #[error("Validation error: {message}")]
    SparseFillPosition { message: String },

    /// A sparse form needs a header naming its positions.
    #[leaf("sparse_header", class = Syntax, summary = "A sparse form has no header.")]
    #[error("Validation error: {message}")]
    SparseHeader { message: String },

    /// A sparse form's suffix is not one the sparse spelling admits.
    #[leaf("sparse_suffix", class = Syntax, summary = "A sparse form's suffix is ill-formed.")]
    #[error("Validation error: {message}")]
    SparseSuffix { message: String },
}

/// `semantic/cfe/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Cfe))]
pub enum Cfe {
    /// A query-scoped value function was called with the wrong number of
    /// arguments.
    #[leaf("arity", class = Syntax, summary = "A value function was called with the wrong arity.")]
    #[error("Validation error: {message}")]
    Arity { message: String },

    /// A code argument (a target-language expression) stood where a value
    /// function takes a value.
    #[leaf("code_argument", class = Syntax, summary = "A code argument stood where a value is taken.")]
    #[error("Validation error: {message}")]
    CodeArgument { message: String },

    /// A guard stood on a curried callable parameter; a guard filters a
    /// value, and a callable parameter takes code.
    #[leaf("guard/position", class = Syntax, summary = "A guard stood on a callable parameter.")]
    #[error("Validation error: {message}")]
    GuardPosition { message: String },

    /// A lambda was applied with the wrong number of arguments.
    #[leaf("lambda_arity", class = Syntax, summary = "A lambda was applied with the wrong arity.")]
    #[error("Validation error: {message}")]
    LambdaArity { message: String },

    /// A value function declares one parameter name twice.
    #[leaf("parameter/duplicate", class = Syntax, summary = "A value function declares a parameter twice.")]
    #[error("Validation error: {message}")]
    ParameterDuplicate { message: String },
}

/// `semantic/compression/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Compression))]
pub enum Compression {
    /// A compression's degree is not one the operator admits.
    #[leaf("degree", class = Syntax, summary = "A compression's degree is not admitted.")]
    #[error("Validation error: {message}")]
    Degree { message: String },

    /// A compression's base relation has no source to compress from.
    #[leaf("sourceless_base", class = Syntax, summary = "A compression's base has no source.")]
    #[error("Validation error: {message}")]
    SourcelessBase { message: String },
}

/// `semantic/expansion/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Expansion))]
pub enum Expansion {
    /// A definition's expansion left an interior slot that nothing at the
    /// use site fills.
    #[leaf("interior_slot", class = Syntax, summary = "An expansion left an unfilled interior slot.")]
    #[error("Validation error: {message}")]
    InteriorSlot { message: String },

    /// A definition's interior was shaped at expansion in a way its
    /// declaration does not admit.
    #[leaf("shaping_interior", class = Syntax, summary = "An expansion shaped an interior it may not.")]
    #[error("Validation error: {message}")]
    ShapingInterior { message: String },

    /// A drill-down written after a condition, a limit or an ordering,
    /// where its dot reads as part of what precedes it.
    #[leaf("placement", class = Syntax, summary = "A drill-down does not follow a table or a pipe step.")]
    #[error("Validation error: {message}")]
    Placement { message: String },
}

/// `semantic/fact_function/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::FactFunction))]
pub enum FactFunction {
    /// A fact function names one column twice across its inputs and
    /// outputs.
    #[leaf("duplicate_name", class = Syntax, summary = "A fact function names a column twice.")]
    #[error("Validation error: {message}")]
    DuplicateName { message: String },

    /// A fact function's output arm reads none of its inputs, so the
    /// function is constant over an unbounded domain.
    #[leaf("output_reads_no_input", class = Syntax, summary = "A fact function's output reads no input.")]
    #[error("Validation error: {message}")]
    OutputReadsNoInput { message: String },

    /// A fact function's rows disagree with its declared width.
    #[leaf("width", class = Syntax, summary = "A fact function's rows disagree with its width.")]
    #[error("Validation error: {message}")]
    Width { message: String },
}

/// `semantic/interior/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Interior))]
pub enum Interior {
    /// Under a non-equality correlation (`<=`, `<`, …) each outer row sees
    /// a different candidate population, and the ranking would be taken
    /// over the wrong one, so the form refuses rather than answer
    /// arbitrarily. Rank explicitly with a `row_number` window after the
    /// join.
    #[leaf("topn/noneq_correlation", class = Syntax, summary = "Interior top-N requires equality correlation.")]
    #[error("Validation error: {message}")]
    TopnNoneqCorrelation { message: String },

    /// A correlated interior is realized by evaluating its correlation at
    /// the enclosing join, which must still read the interior column the
    /// correlation names. An operation inside the interior that cannot keep
    /// that column readable without changing what the interior means — a
    /// set operation, a witness, a grouping that does not group by it —
    /// refuses rather than dropping the obligation.
    #[leaf("correlation/support", class = Syntax, summary = "A correlated interior cannot carry its correlation through this operation.")]
    #[error("Validation error: {message}")]
    CorrelationSupport { message: String },

    /// A member marked optional is the padded side of its join. A dependent
    /// member (a correlated interior, a parameterized application) has no
    /// row without the member it reads, so that member cannot be padded:
    /// its mark could only be absorbed, and a marker spent on nothing is
    /// refused rather than ignored. (Under the written-order fold, where a
    /// later member joins the relation accumulated before it, a mark inside
    /// the accumulated pair is honored and nothing refuses.)
    #[leaf("correlation/marked_source", class = Syntax, summary = "A member marked optional is read by a dependent member.")]
    #[error("Validation error: {message}")]
    CorrelationMarkedSource { message: String },
}

/// `semantic/landing/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Landing))]
pub enum Landing {
    /// A call both binds the pipe with a binder and leaves a hole for it;
    /// one landing, one spelling.
    #[leaf("binder_and_hole", class = Syntax, summary = "A landing was both bound and left as a hole.")]
    #[error("Validation error: {message}")]
    BinderAndHole { message: String },

    /// A piped relation reached a call that discards it: nothing lands it,
    /// so the pipe's input would be silently dropped.
    #[leaf("discarded", class = Syntax, summary = "A piped relation was discarded.")]
    #[error("Validation error: {message}")]
    Discarded { message: String },

    /// A call left two holes for one pipe.
    #[leaf("two_holes", class = Syntax, summary = "Two holes for one pipe.")]
    #[error("Validation error: {message}")]
    TwoHoles { message: String },
}

/// `semantic/mention/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Mention))]
pub enum Mention {
    /// A delimited mention's interior is an identifier the mention grammar
    /// does not admit.
    #[leaf("identifier_interior", class = Syntax, summary = "A mention's interior is not an admitted identifier.")]
    #[error("Validation error: {message}")]
    IdentifierInterior { message: String },

    /// A term is the interior of a mention — the committed extent is table
    /// functors only: a single relation-access term such as people(*),
    /// people(, age >= 30), or orders(id, _, total). Namespace paths,
    /// function terms, pipelines, and joins are not terms; the set of term
    /// kinds is closed.
    #[leaf("term/not_a_term", class = Syntax, summary = "The mention's interior is not an admitted term.")]
    #[error("Validation error: {message}")]
    TermNotATerm { message: String },

    /// The term parses but the format engine takes no position on part of
    /// it — and unformatted bytes never become a match key or a stored
    /// spelling, because the canonical form is both.
    #[leaf("term/unformattable", class = Syntax, summary = "The canonicalizer cannot emit this term.")]
    #[error("Validation error: {message}")]
    TermUnformattable { message: String },
}

/// `semantic/mode/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Mode))]
pub enum Mode {
    /// A mode application's degree is not one the mode admits.
    #[leaf("degree", class = Syntax, summary = "A mode application's degree is not admitted.")]
    #[error("Validation error: {message}")]
    Degree { message: String },

    /// A mode was applied that the fact function does not declare.
    #[leaf("undeclared", class = Syntax, summary = "An undeclared mode was applied.")]
    #[error("Validation error: {message}")]
    Undeclared { message: String },

    /// A mode names an output the fact function does not declare.
    #[leaf("unknown_output", class = Syntax, summary = "A mode names an unknown output.")]
    #[error("Validation error: {message}")]
    UnknownOutput { message: String },
}

/// `semantic/narrowing/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Narrowing))]
pub enum Narrowing {
    /// A narrowing member is not a shape the narrowing grammar admits.
    #[leaf("member", class = Syntax, summary = "A narrowing member is ill-shaped.")]
    #[error("Validation error: {message}")]
    Member { message: String },

    /// Narrowing (.col{...}) iterates a SEQUENCE — every row of this column
    /// is a single object literal, a record, not a sequence of records.
    /// Path into the record instead ((col:.field)), or spell the
    /// one-element sequence ([{...}]). Data-borne non-arrays the compiler
    /// cannot see contribute zero rows at runtime.
    #[leaf("object_literal", class = Syntax, summary = "Narrowing a column whose every row is a single object.")]
    #[error("Validation error: {message}")]
    ObjectLiteral { message: String },
}

/// `semantic/set/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Set))]
pub enum Set {
    /// The arms of one set expression correlate in different modes.
    #[leaf("correlation/mixed_modes", class = Syntax, summary = "A set expression's arms correlate in different modes.")]
    #[error("Validation error: {message}")]
    CorrelationMixedModes { message: String },

    /// A correlation operator stood in a set arm that admits none.
    #[leaf("correlation/operator", class = Syntax, summary = "A correlation operator in a set arm.")]
    #[error("Validation error: {message}")]
    CorrelationOperator { message: String },

    /// A correlation stood in a set-arm position it is not admitted in.
    #[leaf("correlation/position", class = Syntax, summary = "A correlation in an inadmissible set position.")]
    #[error("Validation error: {message}")]
    CorrelationPosition { message: String },

    /// A correlated set arm must be named so the correlation can address
    /// it.
    #[leaf("correlation/unnamed_arm", class = Syntax, summary = "A correlated set arm is unnamed.")]
    #[error("Validation error: {message}")]
    CorrelationUnnamedArm { message: String },
}

/// `semantic/setop/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Setop))]
pub enum Setop {
    /// The minimum-multiplicity gate refuses a correlation operator inside
    /// a set operation whose multiplicity it cannot bound.
    #[leaf("min_multiplicity/correlation_operator", class = Syntax, summary = "A correlation operator under the minimum-multiplicity gate.")]
    #[error("Validation error: {message}")]
    MinMultiplicityCorrelationOperator { message: String },

    /// The minimum-multiplicity gate changes only a correlated union; a
    /// statement where no correlated union spends it acknowledges a danger
    /// it never exercises.
    #[leaf("min_multiplicity/unspent", class = Syntax, summary = "A minimum-multiplicity gate no correlated union spends.")]
    #[error("Validation error: {message}")]
    MinMultiplicityUnspent { message: String },

    /// The minimum-multiplicity gate pairs whole rows; a correlation
    /// comparing only some of the columns the arms share leaves which copy
    /// pairs to row order.
    #[leaf("min_multiplicity/partial", class = Syntax, summary = "A minimum-multiplicity correlation compares only some shared columns.")]
    #[error("Validation error: {message}")]
    MinMultiplicityPartial { message: String },
}

/// `semantic/set_operation/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::SetOperation))]
pub enum SetOperation {
    /// A positional set operation's operands publish different numbers of
    /// columns.
    #[leaf("column_count_mismatch", class = Syntax, summary = "Set-operation operands differ in column count.")]
    #[error("Validation error: {message}")]
    ColumnCountMismatch { message: String },

    /// A name-aligned set operation's operands publish different names.
    #[leaf("column_name_mismatch", class = Syntax, summary = "Set-operation operands differ in column names.")]
    #[error("Validation error: {message}")]
    ColumnNameMismatch { message: String },
}

/// `semantic/using/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Using))]
pub enum Using {
    /// `using all` found no column name both sides share.
    #[leaf("all/no-shared-columns", class = Syntax, summary = "`using all` found no shared columns.")]
    #[error("Validation error: {message}")]
    AllNoSharedColumns { message: String },

    /// A merge key at the head of an existence or a scalar subquery in a
    /// definition's body, where no parameter answers it. The natural merge
    /// `.*` in that place names no key at all and is refused the same way:
    /// name the key, `.(k)`.
    #[leaf("unanchored", class = Syntax, summary = "A merge key names nothing it can match.")]
    #[error("Validation error: {message}")]
    Unanchored { message: String },

    /// A merge key written after something other than the table it joins.
    #[leaf("placement", class = Syntax, summary = "A merge key does not follow the table it joins.")]
    #[error("Validation error: {message}")]
    Placement { message: String },
}

/// `semantic/window/…`
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Taxon)]
#[taxon(lineage(DelightQLError::Semantic, Semantic::Window))]
pub enum Window {
    /// A windowed function was called without a window specification.
    #[leaf("needs_window", class = Syntax, summary = "A windowed function was called without a window.")]
    #[error("Validation error: {message}")]
    NeedsWindow { message: String },

    /// A window specification was attached to a function that is not a
    /// window function.
    #[leaf("not_a_window", class = Syntax, summary = "A window was attached to a non-window function.")]
    #[error("Validation error: {message}")]
    NotAWindow { message: String },

    /// A window was evaluated by a condition a join evaluates per pair of
    /// rows. Compute the window in an earlier stage and join on its column.
    #[leaf("on_join", class = Syntax, summary = "A window was evaluated by a join's condition.")]
    #[error("Validation error: {message}")]
    OnJoin { message: String },

    /// A guard was written on a window function that is not an aggregate. A
    /// guard filters the contributions an aggregate reads; a ranking or
    /// offset function reads none.
    #[leaf("guard", class = Syntax, summary = "A guard was written on a window function that is not an aggregate.")]
    #[error("Validation error: {message}")]
    Guard { message: String },
}
