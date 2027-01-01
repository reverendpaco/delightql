// Declared GLR forks. Each entry names a set of productions that share a
// prefix and are told apart by a LATER token — never by classifying content.
module.exports = $ => [
  // A bare singleton's value may end a statement, and statements are not
  // separated by a token: a following word either continues the value
  // (`x not in (…)`) or names the next statement (`not(*)`).
  [$.bare_singleton, $.probe],
  // After a bare singleton's value, `;` either writes a second row — the
  // refusal witness — or joins the chain to a relation operand.
  [$.bare_singleton],
  // A literal word in a bare singleton's column is the literal, as in a
  // header, and the identifier reading loses the tie.
  [$._keyword_as_identifier, $.bare_singleton],
  // The subject now stands OUTSIDE the heading, so every named form shares the
  // bare `predicate_identifier` prefix and forks on the token after it.
  [$.fact_form, $.fact_function, $.fo_rule, $.ho_fact_form, $.ho_rule, $.relation_name, $.sigma_rule],
  // A query-scoped binding's head and a relation read share the bare name;
  // the group after it — heading, or parameter group — tells them apart.
  // A query-scoped fact function has no neck: the `->` inside its group is
  // what tells it from the read.
  [$.relation_name, $.standard_cte, $.ho_cte, $.sigma_cte, $.fact_function, $.query_fact, $.ho_fact_form],
  [$.standard_cte, $.sigma_cte],
  // `f(a, …` — a sigma parameter, a head term and a fact function's input
  // share the bare name; the `->` or the neck after the group decides.
  [$.sigma_cte, $.head_term, $.scalar_param, $.fact_function],
  [$.rule_param, $.declared_relation_param, $.open_relation_param, $.predicate_identifier],
  [$.callee, $.relation_name],
  [$.mutation_source],
  [$.namespace],
  [$.namespace, $.qualifier_name],
  [$.effect_chain, $.relex],
  [$.let_free_relex],
  [$.let_block],
  // A block of DDL annotations alone takes no divider; with a definition
  // among them it is a let block and takes one. The divider, or its absence,
  // decides.
  [$.ddl_block, $.let_block],
  [$.ddl_block],
  // A definition's body may open with a preamble, and a `(~~ddl …~~)` stands
  // in both the doc slot and the preamble; the token after it decides which.
  [$.ddl_block, $.let_block, $.definition_annotation],
  [$.doc_slot],
  [$.binary_connective, $.comma_continuation],
  [$.binary_connective, $.corresponding_union_continuation],
  [$.binary_connective, $.minus_continuation],
  // `f(-…` — a negated argument and a minus continuation share the `-` and
  // the name after it; the group after the name tells them apart: `(` opens
  // a relation (`f(- g(*))`), `:(` a call and anything else a reference
  // (`f(-x)`).
  [$.unary_negation, $.minus_sigil],
  [$.binary_connective, $.positional_union_continuation],
  [$.binary_connective, $.smart_union_continuation],
  [$.reference, $.slot],
  [$.constraint_term, $.domain_expression],
  // Two segments or three is decided by the token AFTER the second name, so
  // the refusal witness and the ordinary qualified reference fork here.
  [$.named_reference, $.qualifier],
  // `f(*)…` — a glob supplying a parameter and a glob HEAD share their whole
  // prefix; the token after the group tells them apart.
  // `f(_(x …` — a sparse fill opening a lifted row and an anonymous relation
  // opening an argument list share `_(` and the name after it; the token after
  // THAT one decides.
  [$.named_reference, $.sparse_fill],
  [$.ho_argument, $.non_infix_application],
  [$.head_term, $.named_reference],
  // `f!(1 as x` — a CTE head naming its supplied constant and a slot the
  // ruled teaching refuses share the term and the `as`; the group's role is
  // settled by what closes it.
  [$.head_term, $.non_infix_application],
  [$.head_term, $.scalar_param, $.sigma_rule],
  [$.head_term, $.scalar_param, $.sigma_cte],
  // `p(x)…` in a let block: a heading term and a scalar formal share the
  // name; the group after the parens decides.
  [$.head_term, $.scalar_param],
  // `p(x)…`, `p(1)…`, `p(f(x))…` in a let block: the first group of a
  // query-scoped binding is either a heading (standard_cte) or a parameter
  // group (ho_cte), and its terms are heading terms, formals, or — read as a
  // relation's own argument row — a call's arguments; the group after the
  // parens decides.
  [$.head_term, $.ho_param],
  [$.head_term, $.scalar_param, $.named_reference],
  [$.ho_argument, $.head_term, $.ho_param, $.non_infix_application],
  [$.fact_datum, $.head_term],
  [$.fact_datum, $.head_term, $.ho_param],
  [$.fact_datum, $.head_term, $.non_infix_application],
  [$.fact_datum, $.head_term, $.ho_param, $.non_infix_application],
  [$.fact_function, $.head_term, $.named_reference, $.scalar_param, $.sigma_rule],
  [$.fact_function, $.head_term, $.named_reference, $.scalar_param, $.sigma_cte],
  [$.fact_function, $.sigma_rule],
  [$.fact_function, $.sigma_cte],
  [$.named_out_item],
  // `p(7) …` — a literal opens a fact, a table's grounded head and a
  // predicate's head alike; the neck and the body decide.
  [$.literal_param, $.ground],
  // `~> k:~> {…} as n` — the name belongs to what the reduction publishes,
  // not to the stage the chain is in. Both readings parse; the fork is here.
  // `naming` carries the dynamic precedence that settles it.
  [$.metadata_group],
  [$.domain_expression, $.operand],
  [$.function_application, $.operand],
  [$.infix_operator],
  [$.comparison, $.infix_operator],
  [$.out_value, $.parenthesized_operand],
  [$.out_value, $.probe_row],
  [$.disregarded, $.skipped],
  [$.composition_input, $.landing],
  [$.domain_hole, $.non_infix_application],
  [$.domain_activate, $.glob],
  // KEYWORD-SPELLED IDENTIFIERS. Every keyword WORD is also an identifier,
  // so wherever a keyword's own production and a name are both admissible
  // the parser forks and the LATER token decides: `as` after a relation is
  // the alias unless `(` follows; `null` in value position is the literal
  // unless `:(` or `.` follows; `and`/`or` after an operand are the
  // connectives unless the shape says otherwise. Where both readings survive
  // the whole statement, the identifier reading carries negative dynamic
  // precedence and the keyword's production wins.
  [$.effrelex, $.effect_chain],
  [$._keyword_as_identifier, $.literal],
  [$._keyword_as_identifier, $.stage_name, $.argumentative_stage],
  [$.witness, $.existence, $.sigma_application],
  [$.constant_rule, $.probe],
  [$.out_value, $.probe],
  [$.function_rule, $.probe],
  [$.cfe, $.probe],
  // THE CROSSING'S TWO STRATA MEET THE CONNECTIVE TIER. After a complete
  // connective-free truth (`+f(x)`, `x > 1`) the parser does not know
  // whether it is a connective's operand or a crossed value — the left
  // operand of a comparison, or a whole crossed value; after a connective
  // run, whether it is the whole truth or a crossed value. The token after
  // decides.
  [$.crossed_truth, $._connective_operand],
  [$._infix_truth, $._connective_operand],
  [$.truth_expression, $._infix_truth],
  // And after an operand or a run, the next `and`, `or`, `has` or comma may
  // continue the run or begin the next form — a relation or definition
  // NAMED by the word, or the comma member after a case arm — so the run
  // and the form fork there. None of these ranks the two connectives: a
  // mixed run derives only as the refusal witness, and the fork is only ever
  // between one run and what follows it.
  [$.conjunction_expression],
  [$.disjunction_expression],
  [$._comma_conjunction],
  // The refusal witness shares every prefix with the lawful runs: a
  // one-connective run is complete until the OTHER connective arrives, and
  // that token is what makes the witness.
  [$.truth_expression, $.conjunction_expression, $.mixed_connective_run],
  [$.truth_expression, $.disjunction_expression, $.mixed_connective_run],
  [$.conjunction_expression, $.mixed_connective_run],
  [$.disjunction_expression, $.mixed_connective_run],
  [$.conjunction_expression, $.mixed_connective_run, $._comma_conjunction],
  [$.truth_expression, $.conjunction_expression, $.mixed_connective_run, $._comma_conjunction],
  [$.mixed_connective_run],
  [$.conjunction_expression, $.disjunction_expression, $.mixed_connective_run],
  [$.disjunction_expression, $.mixed_connective_run, $._comma_conjunction],
  [$.conjunction_expression, $.disjunction_expression, $.mixed_connective_run, $._comma_conjunction],
  [$.lone_fact, $.relation_name, $.query_fact, $.standard_cte, $.ho_cte, $.sigma_cte, $.ho_fact_form, $.fact_function],
  [$.lone_fact, $.query_fact],
  [$.predicate_identifier, $.cfe],
  [$.predicate_identifier, $.named_reference],
  [$._literal_word, $.literal],
  [$.head_term, $.sigma_rule, $.scalar_param, $.fact_function],
  // `f(a.b …` — a value argument and the first cell of rows that fill the
  // parentheses share their whole prefix; the `;` or the `)` tells them apart.
  [$.datum, $.value_argument],
  [$.head_term, $.ho_param, $.non_infix_application],
];
