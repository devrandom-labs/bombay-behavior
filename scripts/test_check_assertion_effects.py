"""Regression cases for assertion-side effect detection."""

import unittest

from scripts.check_assertion_effects import violations


class AssertionEffectsTests(unittest.TestCase):
    def test_mutating_helper_inside_nested_assertion_is_rejected(self):
        source = "assert!(matches!(release(&mut actor), Ok(_)));"
        self.assertEqual(list(violations(source)), [1])

    def test_assert_matches_macro_family_is_checked(self):
        for macro in ("assert_matches!", "debug_assert_matches!"):
            source = f"{macro}(queue.pop_front(), Some(1));"
            with self.subTest(macro):
                self.assertEqual(list(violations(source)), [1])

    def test_rustdoc_example_assertions_are_checked_while_ordinary_comments_are_ignored(self):
        doc_violation = "/// ```\n/// assert!(queue.push(1).is_ok());\n/// ```\npub fn f() {}\n"
        self.assertEqual(list(violations(doc_violation)), [2])

        non_doc_comment = "// assert!(queue.push(1).is_ok());\n/* assert!(queue.pop().is_some()); */\n"
        self.assertEqual(list(violations(non_doc_comment)), [])

    def test_consuming_method_inside_equality_is_rejected(self):
        source = "assert_eq!(items.into_iter().collect::<Vec<_>>(), [1]);"
        self.assertEqual(list(violations(source)), [1])

    def test_collection_mutating_methods_are_rejected(self):
        for method in (
            "push(1)",
            "push_front(1)",
            "push_back(1)",
            "pop_front()",
            "pop_back()",
            "drain(..)",
            "extend([1])",
            "extend::<[u8; 1]>([1])",
            "replace(1)",
            "swap_remove(0)",
            "retain(|_| true)",
            "clear()",
            "truncate(0)",
            "append(&mut other)",
            "split_off(1)",
        ):
            source = f"assert!(queue.{method}.is_some());"
            with self.subTest(method):
                self.assertEqual(list(violations(source)), [1])

    def test_bracket_and_brace_assertion_delimiters_are_checked(self):
        for source in (
            "assert![queue.push(1).is_ok()];",
            "assert!{queue.pop_front().is_some()};",
            "debug_assert_eq![queue.pop_back(), Some(1)];",
            "prop_assert_ne!{items.swap_remove(0), 2};",
        ):
            with self.subTest(source):
                self.assertEqual(list(violations(source)), [1])

    def test_comments_inside_assertion_cannot_hide_later_side_effects(self):
        for source in (
            "assert!(ok // )\n && queue.take().is_some());",
            "assert!(ok /* ) */ && queue.push(1).is_ok());",
            "assert!(ok /* outer /* inner ) */ still comment ) */ && queue.pop_front().is_some());",
        ):
            with self.subTest(source):
                self.assertEqual(list(violations(source)), [1])

    def test_raw_strings_inside_assertion_cannot_hide_later_side_effects(self):
        for source in (
            'assert_eq!(label, r#"")"#);',
            'assert!(label == r#"")"# && queue.push(1).is_ok());',
            'assert!(bytes == br##"")""## && queue.pop_front().is_some());',
        ):
            with self.subTest(source):
                expected = [1] if "queue." in source else []
                self.assertEqual(list(violations(source)), expected)

    def test_assertions_inside_strings_are_ignored(self):
        for source in (
            'let text = "assert!(queue.push(1).is_ok())";',
            'let text = r#"assert!(queue.push(1).is_ok())"#;',
        ):
            with self.subTest(source):
                self.assertEqual(list(violations(source)), [])

    def test_unterminated_or_mismatched_assertions_are_flagged(self):
        for source in (
            "assert!(queue.is_empty()",
            "assert![queue.is_empty()",
            "assert!(queue.is_empty()]",
            'assert!(label == r#"unclosed',
            "assert!(ok /* unclosed comment",
        ):
            with self.subTest(source):
                self.assertEqual(list(violations(source)), [1])

    def test_required_call_before_assertion_is_accepted(self):
        source = "let result = release(&mut actor);\nassert_eq!(result.sends.len(), 1);"
        self.assertEqual(list(violations(source)), [])

    def test_temporary_mutable_source_comparison_is_accepted(self):
        source = "assert_eq!(source, &mut Source(3));"
        self.assertEqual(list(violations(source)), [])

    def test_mutable_argument_of_any_call_is_rejected(self):
        for source in (
            "assert_eq!(advance(&mut actor), 1);",
            "assert!(advance(first, (1, 2), &mut actor).is_ok());",
            "assert_eq!(actor.poll(&mut context), Ready(1));",
            "assert_eq!(advance([&mut actor]), 1);",
            "assert_eq!(advance::<Route>(& mut actor), 1);",
        ):
            with self.subTest(source):
                self.assertEqual(list(violations(source)), [1])

    def test_mutable_pattern_is_accepted(self):
        source = "assert!(matches!(source, &mut Source(3)));"
        self.assertEqual(list(violations(source)), [])

    def test_mutable_operand_after_a_finished_call_is_accepted(self):
        source = "assert_eq!(starting.source(), &mut Source(3));"
        self.assertEqual(list(violations(source)), [])

    def test_owning_helper_is_rejected(self):
        for helper in (
            "status",
            "replies",
            "operations",
            "delivered",
            "terminal",
            "unexpected",
            "diagnosed_exits",
            "phases",
            "delivered::<Route>",
        ):
            source = f"assert_eq!({helper}(actions), expected);"
            with self.subTest(source):
                self.assertEqual(list(violations(source)), [1])

    def test_local_helper_taking_an_owned_value_is_rejected(self):
        for signature in (
            "fn exits(actions: Acted<Route>) -> usize",
            "fn exits(mut actions: Actions<A, B>) -> usize",
            "fn exits<Route: Into<Vec<u8>>, F: Fn(u8) -> u8>(first: F, acted: Acted<Route>,)",
            "pub(crate) fn exits(\n    snapshot: roster::FixedSnapshot<Service>,\n) -> usize",
            "fn exits(Actions { sends, .. }: Actions<A, B>) -> usize",
            "type Step = behavior::Actions<A>;\nfn exits(step: Step) -> usize",
            "type Step = Acted<A>;\ntype Next<R> = Step;\nfn exits(step: Next<u8>) -> usize",
        ):
            for call in ("exits(value)", "exits::<Route>(value)"):
                source = f"{signature} {{ 0 }}\nassert_eq!({call}, 1);"
                with self.subTest(source):
                    lines = [source.count("\n") + 1]
                    self.assertEqual(list(violations(source)), lines)

    def test_local_helper_without_an_owned_parameter_is_accepted(self):
        for signature in (
            "fn exits(actions: &Acted<Route>) -> usize",
            "fn exits(actions: &'a Actions<A, B>) -> usize",
            "fn exits(actions: Vec<Acted<Route>>) -> usize",
            "fn exits(count: usize) -> Actions<A, B>",
            "fn exits(convert: fn(u8) -> Acted<Route>) -> usize",
            "fn other(actions: Acted<Route>) -> usize",
        ):
            source = f"{signature} {{ 0 }}\nassert_eq!(exits(value), 1);"
            with self.subTest(source):
                self.assertEqual(list(violations(source)), [])

    def test_method_with_the_name_of_a_local_helper_is_accepted(self):
        source = "fn exits(actions: Acted<Route>) {}\nassert_eq!(value.exits(), 1);"
        self.assertEqual(list(violations(source)), [])

    def test_method_or_path_with_a_helper_name_is_accepted(self):
        source = "assert_eq!(snapshot.status(), Snapshot::status(&snapshot));"
        self.assertEqual(list(violations(source)), [])

    def test_parenthesis_character_does_not_hide_a_later_call(self):
        source = "assert_eq!('(', items.into_iter().next().unwrap());"
        self.assertEqual(list(violations(source)), [1])


if __name__ == "__main__":
    unittest.main()
