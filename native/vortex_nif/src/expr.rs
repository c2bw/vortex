use std::cell::RefCell;

use rustler::{Atom, Encoder, Env, Term};
use vortex::array::scalar_fn::builtin::literal::Literal;
use vortex::dtype::{DType, FieldName, Nullability, PType};
use vortex::expr::{self, BoundExpression, Expression};
use vortex::scalar::{NumericOperator, Scalar};
use vortex::temporal::datetime::{AnyTemporal, TemporalMetadata, TemporalRounding, TimeUnit};
use vortex::temporal::replace_time_zone::ReplaceTimeZoneOptions;

use crate::functions::{Function, Part, Pattern, Period};
use crate::{atoms, convert};

type BinaryBuilder = fn(Expression, Expression) -> Expression;

const MAX_EXPR_NODES: usize = 1024;
const MAX_EXPR_DEPTH: usize = 32;

const MAX_UPSTREAM_BYTES: usize = 1024 * 1024;

/// An expression error code with the schema facts that explain it. Literal values are never
/// included.
pub struct Failure {
    code: Atom,
    detail: Option<Detail>,
}

enum Detail {
    UnknownField(Vec<String>),
    Mismatch(Atom, DType, DType),
    /// A plain value beside an operand of this dtype.
    Literal(Atom, DType),
}

impl From<Atom> for Failure {
    fn from(code: Atom) -> Self {
        Self { code, detail: None }
    }
}

impl Encoder for Failure {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        let pairs = match &self.detail {
            None => return self.code.encode(env),
            Some(Detail::UnknownField(path)) => vec![
                (atoms::reason(), atoms::unknown_field().encode(env)),
                (atoms::path(), path.encode(env)),
            ],
            Some(Detail::Mismatch(operator, left, right)) => vec![
                (atoms::reason(), atoms::dtype_mismatch().encode(env)),
                (atoms::operator(), operator.encode(env)),
                (atoms::left(), convert::schema(env, left, 0)),
                (atoms::right(), convert::schema(env, right, 0)),
            ],
            Some(Detail::Literal(operator, dtype)) => vec![
                (atoms::reason(), atoms::literal_mismatch().encode(env)),
                (atoms::operator(), operator.encode(env)),
                (atoms::dtype(), convert::schema(env, dtype, 0)),
            ],
        };
        match Term::map_from_pairs(env, &pairs) {
            Ok(details) => (self.code, details).encode(env),
            Err(_) => self.code.encode(env),
        }
    }
}

pub struct Compiler<'a> {
    scope: &'a DType,
    nodes: usize,
    bytes: usize,
    /// Wrap integer divisors in the zero-divisor guard. The guard is local to this library's
    /// sessions, so expressions exported to the upstream format are built without it.
    guard: bool,
    /// The first schema problem found, reported with the error code.
    detail: RefCell<Option<Detail>>,
}

impl<'a> Compiler<'a> {
    pub fn new(scope: &'a DType) -> Self {
        Self {
            scope,
            nodes: MAX_EXPR_NODES,
            bytes: 1024 * 1024,
            guard: true,
            detail: RefCell::new(None),
        }
    }

    /// Serializes an expression as an upstream `vortex.expr` protobuf after type checking
    /// it against the scope.
    pub fn export(scope: &'a DType, term: Term) -> Result<Vec<u8>, Atom> {
        use prost::Message;
        use vortex::expr::proto::ExprSerializeProtoExt;
        let mut compiler = Self {
            guard: false,
            ..Self::new(scope)
        };
        let expression = compiler.lower(term, 0)?;
        expression
            .bind(scope)
            .map_err(|_| atoms::invalid_expression())?;
        let proto = expression
            .serialize_proto()
            .map_err(|_| atoms::unsupported_operation())?;
        Ok(proto.encode_to_vec())
    }

    /// Every field of a table brings a few nodes of its own, such as a cast of a column, so that
    /// the budget limits what is computed and not how wide a table may be.
    pub fn allow_fields(&mut self, count: usize) {
        self.nodes = self.nodes.saturating_add(count.saturating_mul(4));
    }

    pub fn compile(&mut self, term: Term) -> Result<BoundExpression, Failure> {
        let result = self.lower(term, 0).and_then(|expression| {
            expression
                .bind(self.scope)
                .map_err(|_| atoms::invalid_expression())
        });
        result.map_err(|code| Failure {
            code,
            detail: self.detail.take(),
        })
    }

    /// Records the operand dtypes of a failed operator and returns its error code.
    fn mismatch(&self, operator: Atom, left: DType, right: DType) -> Atom {
        self.detail
            .borrow_mut()
            .get_or_insert(Detail::Mismatch(operator, left, right));
        atoms::type_mismatch()
    }

    /// Rejects a path that names no field, before upstream reports it without the name.
    fn resolve(&self, fields: &[String]) -> Result<(), Atom> {
        let mut scope = self.scope;
        for field in fields {
            let child = scope.as_struct_fields_opt().and_then(|children| {
                let index = children.find(field.as_str())?;
                children.field_dtypes().nth(index)
            });
            let Some(child) = child else {
                self.detail
                    .borrow_mut()
                    .get_or_insert(Detail::UnknownField(fields.to_vec()));
                return Err(atoms::invalid_expression());
            };
            scope = child;
        }
        Ok(())
    }

    /// Converts a plain value to the dtype of the operand beside it.
    fn infer(&mut self, op: Atom, value: Term, dtype: &DType) -> Result<Expression, Atom> {
        self.nodes = self
            .nodes
            .checked_sub(1)
            .ok_or_else(atoms::resource_limit)?;
        // Only a branch of a conditional may be a plain nil.
        if op == atoms::if_else() && value.decode::<Atom>().is_ok_and(|v| v == atoms::nil()) {
            return Ok(expr::lit(Scalar::null(dtype.as_nullable())));
        }
        self.infer_scalar(op, value, dtype).map(expr::lit)
    }

    fn infer_scalar(&mut self, op: Atom, value: Term, dtype: &DType) -> Result<Scalar, Atom> {
        let dtype = dtype.as_nonnullable();
        let scalar = if value.is_integer() && dtype.is_float() {
            // 5 means 5.0 here, unless a float would round it.
            value
                .decode::<i64>()
                .ok()
                .filter(|value| value.unsigned_abs() <= 1 << 53)
                .ok_or_else(atoms::overflow)
                .and_then(|integer| {
                    let float = (integer as f64).encode(value.get_env());
                    convert::scalar_input(float, &dtype, &mut self.bytes)
                })
        } else if value.is_integer() && dtype.is_decimal() {
            // Columns take unscaled integers, so 5 would silently mean 0.05 at scale 2.
            Err(atoms::schema_mismatch())
        } else {
            convert::scalar_input(value, &dtype, &mut self.bytes)
        };
        scalar.map_err(|code| {
            if code == atoms::resource_limit() {
                return code;
            }
            self.detail
                .borrow_mut()
                .get_or_insert(Detail::Literal(op, dtype));
            if code == atoms::schema_mismatch() {
                atoms::type_mismatch()
            } else {
                code
            }
        })
    }

    /// Lowers two operands of the same dtype, one of which may be a plain value.
    fn operands(
        &mut self,
        op: Atom,
        first: Term,
        second: Term,
        depth: usize,
    ) -> Result<(Expression, Expression), Atom> {
        match (untyped(first), untyped(second)) {
            (None, None) => Ok((self.lower(first, depth)?, self.lower(second, depth)?)),
            (None, Some(value)) => {
                let lhs = self.lower(first, depth)?;
                let dtype = self.type_of(&lhs)?;
                let rhs = self.infer(op, value, &dtype)?;
                Ok((lhs, rhs))
            }
            (Some(value), None) => {
                let rhs = self.lower(second, depth)?;
                let dtype = self.type_of(&rhs)?;
                Ok((self.infer(op, value, &dtype)?, rhs))
            }
            (Some(_), Some(_)) => Err(atoms::invalid_expression()),
        }
    }

    fn pack(&mut self, fields: Term, depth: usize) -> Result<Expression, Atom> {
        let count = fields
            .list_length()
            .map_err(|_| atoms::invalid_expression())?;
        if count == 0 {
            return Err(atoms::invalid_expression());
        }
        if count > convert::MAX_FIELDS {
            return Err(atoms::resource_limit());
        }
        self.allow_fields(count);
        let fields: Vec<(String, Term)> =
            fields.decode().map_err(|_| atoms::invalid_expression())?;
        let mut names = std::collections::HashSet::with_capacity(count);
        let mut children = Vec::with_capacity(count);
        for (name, term) in fields {
            if name.len() > 4096 || !names.insert(name.clone()) {
                return Err(atoms::invalid_expression());
            }
            children.push((name, self.lower(term, depth)?));
        }
        self.checked(expr::pack(children, Nullability::NonNullable))
    }

    fn exclude(&mut self, input: Term, names: Term, depth: usize) -> Result<Expression, Atom> {
        let input = self.lower(input, depth)?;
        let source = self.type_of(&input)?;
        let Some(fields) = source.as_struct_fields_opt() else {
            return Err(atoms::type_mismatch());
        };
        if names
            .list_length()
            .map_or(true, |count| count > convert::MAX_FIELDS)
        {
            return Err(atoms::invalid_expression());
        }
        let names: Vec<String> = names.decode().map_err(|_| atoms::invalid_expression())?;
        for name in &names {
            if fields.field(name.as_str()).is_none() {
                self.detail
                    .borrow_mut()
                    .get_or_insert(Detail::UnknownField(vec![name.clone()]));
                return Err(atoms::invalid_expression());
            }
        }
        let names: Vec<FieldName> = names.into_iter().map(FieldName::from).collect();
        self.checked(expr::select_exclude(names, input))
    }

    fn lower(&mut self, term: Term, depth: usize) -> Result<Expression, Atom> {
        if depth >= MAX_EXPR_DEPTH {
            return Err(atoms::resource_limit());
        }
        self.nodes = self
            .nodes
            .checked_sub(1)
            .ok_or_else(atoms::resource_limit)?;
        if term.decode::<Atom>().ok() == Some(atoms::expr_root()) {
            return Ok(expr::root());
        }
        // Each arity has a function of its own: this recursion runs on a dirty scheduler thread,
        // whose stack is only 320 KiB, so its frames must stay small.
        if let Ok((op, first, second, third)) = term.decode::<(Atom, Term, Term, Term)>() {
            return if op == atoms::if_else() {
                self.conditional(first, second, third, depth)
            } else if op == atoms::in_set() {
                self.membership(first, second, third, depth)
            } else if op == atoms::call() {
                self.call(first, second, third, depth + 1)
            } else {
                Err(atoms::invalid_expression())
            };
        }
        if let Ok((op, first, second)) = term.decode::<(Atom, Term, Term)>() {
            return self.two(op, first, second, depth);
        }
        if let Ok((op, operand)) = term.decode::<(Atom, Term)>() {
            return self.one(op, operand, depth);
        }
        Err(atoms::invalid_expression())
    }

    /// Lowers `{:call, name, option, arguments}`, the functions that this library adds.
    #[inline(never)]
    fn call(
        &mut self,
        name: Term,
        option: Term,
        args: Term,
        depth: usize,
    ) -> Result<Expression, Atom> {
        let invalid = |_| atoms::invalid_expression();
        let name: Atom = name.decode().map_err(invalid)?;
        if args.list_length().map_err(invalid)? > MAX_EXPR_NODES {
            return Err(atoms::resource_limit());
        }
        let args: Vec<Term> = args.decode().map_err(invalid)?;
        if name == atoms::concat() {
            let args = args
                .into_iter()
                .map(|arg| match untyped(arg) {
                    Some(value) => self.infer(name, value, &DType::Utf8(Nullability::NonNullable)),
                    None => self.lower(arg, depth),
                })
                .collect::<Result<Vec<_>, _>>()?;
            return self.checked(Function::Concat.call(args));
        }
        if name == atoms::rem() {
            let [left, right] = args[..] else {
                return Err(atoms::invalid_expression());
            };
            let (left, right) = self.operands(name, left, right, depth)?;
            self.same_type(name, &left, &right)?;
            return self.checked(Function::Remainder.call([left, right]));
        }
        let [input] = args[..] else {
            return Err(atoms::invalid_expression());
        };
        let input = self.lower(input, depth)?;
        let source = self.type_of(&input)?;
        if name == atoms::change_time_unit() {
            return self.time_unit(input, &source, option);
        }
        if name == atoms::time_bucket() {
            let seconds: i64 = option.decode().map_err(invalid)?;
            if seconds < 1 || 86_400 % seconds != 0 {
                return Err(atoms::invalid_expression());
            }
            let zoned = timestamp_zone(&source).ok_or_else(atoms::type_mismatch)?;
            let mut inputs = vec![input.clone()];
            if zoned {
                let options = ReplaceTimeZoneOptions {
                    time_zone: None,
                    null_on_non_existent: false,
                };
                inputs.push(expr::replace_time_zone(input, expr::lit("raise"), options));
            }
            return self.checked(Function::Bucket(seconds).call(inputs));
        }
        if name == atoms::matches() {
            let pattern: String = option.decode().map_err(invalid)?;
            let pattern = Pattern::new(&pattern).ok_or_else(atoms::invalid_expression)?;
            return self.checked(Function::Matches(pattern).call([input]));
        }
        let clock = [
            (atoms::hour(), Part::Hour),
            (atoms::minute(), Part::Minute),
            (atoms::second(), Part::Second),
        ];
        if let Some((_, part)) = clock.into_iter().find(|(tag, _)| *tag == name) {
            let time = if timestamp_zone(&source).is_some() {
                expr::timestamp_to_time(input)
            } else {
                input
            };
            return self.checked(Function::Part(part).call([time]));
        }
        let parts = [
            (atoms::year(), Part::Year),
            (atoms::quarter(), Part::Quarter),
            (atoms::month(), Part::Month),
            (atoms::day(), Part::Day),
            (atoms::weekday(), Part::Weekday),
        ];
        let part = parts.into_iter().find(|(tag, _)| *tag == name);
        if part.is_some() || name == atoms::start_of() {
            let function = match part {
                Some((_, part)) => Function::Part(part),
                None => {
                    let option: Atom = option.decode().map_err(invalid)?;
                    let periods = [
                        (atoms::week(), Period::Week),
                        (atoms::month(), Period::Month),
                        (atoms::quarter(), Period::Quarter),
                        (atoms::year(), Period::Year),
                    ];
                    let period = periods.into_iter().find(|(tag, _)| *tag == option);
                    Function::StartOf(period.ok_or_else(atoms::invalid_expression)?.1)
                }
            };
            let date = if timestamp_zone(&source).is_some() {
                expr::timestamp_to_date(input)
            } else {
                input
            };
            return self.checked(function.call([date]));
        }
        let rounds = [
            (atoms::floor(), Function::Floor),
            (atoms::ceil(), Function::Ceil),
        ];
        let round = if name == atoms::round() {
            let digits: u8 = option.decode().map_err(invalid)?;
            if digits > 15 {
                return Err(atoms::invalid_expression());
            }
            Some(Function::Round(digits))
        } else {
            rounds
                .into_iter()
                .find(|(tag, _)| *tag == name)
                .map(|(_, function)| function)
        };
        if let Some(round) = round {
            // Integers are round already.
            return if source.is_int() {
                Ok(input)
            } else {
                self.checked(round.call([input]))
            };
        }
        for (tag, function) in [
            (atoms::abs(), Function::Abs),
            (atoms::upper(), Function::Upper),
            (atoms::trim(), Function::Trim),
        ] {
            if name == tag {
                return self.checked(function.call([input]));
            }
        }
        Err(atoms::invalid_expression())
    }

    /// Stores a time in another unit, dropping what a coarser one cannot hold.
    fn time_unit(&self, input: Expression, source: &DType, unit: Term) -> Result<Expression, Atom> {
        let unit: Atom = unit.decode().map_err(|_| atoms::invalid_expression())?;
        let units = [
            (atoms::ns(), TimeUnit::Nanoseconds),
            (atoms::us(), TimeUnit::Microseconds),
            (atoms::ms(), TimeUnit::Milliseconds),
            (atoms::seconds(), TimeUnit::Seconds),
        ];
        let unit = units.into_iter().find(|(tag, _)| *tag == unit);
        let unit = unit.ok_or_else(atoms::invalid_expression)?.1;
        let current = source
            .as_extension_opt()
            .and_then(|ext| ext.metadata_opt::<AnyTemporal>())
            .filter(|metadata| !matches!(metadata, TemporalMetadata::Date(_)))
            .ok_or_else(atoms::type_mismatch)?
            .time_unit();
        if current == unit {
            return Ok(input);
        }
        self.checked(expr::change_time_unit(input, unit, TemporalRounding::Floor))
    }

    #[inline(never)]
    fn conditional(
        &mut self,
        first: Term,
        second: Term,
        third: Term,
        depth: usize,
    ) -> Result<Expression, Atom> {
        let op = atoms::if_else();
        let condition = self.lower(first, depth + 1)?;
        let (then_value, else_value) = self.operands(op, second, third, depth + 1)?;
        if !matches!(self.type_of(&condition)?, DType::Bool(_)) {
            return Err(atoms::type_mismatch());
        }
        self.same_type(op, &then_value, &else_value)?;
        self.checked(expr::case_when(condition, then_value, else_value))
    }

    #[inline(never)]
    fn membership(
        &mut self,
        first: Term,
        second: Term,
        third: Term,
        depth: usize,
    ) -> Result<Expression, Atom> {
        let op = atoms::in_set();
        let input = self.lower(first, depth + 1)?;
        let source = self.type_of(&input)?;
        let infer = second
            .decode::<Atom>()
            .is_ok_and(|tag| tag == atoms::infer());
        let dtype = if infer {
            source.as_nonnullable()
        } else {
            convert::dtype(second)?
        };
        let len = third
            .list_length()
            .map_err(|_| atoms::invalid_expression())?;
        if len > MAX_EXPR_NODES {
            return Err(atoms::resource_limit());
        }
        let values: rustler::ListIterator =
            third.decode().map_err(|_| atoms::invalid_expression())?;
        let values = values
            .map(|value| {
                if infer {
                    self.infer_scalar(op, value, &dtype)
                } else {
                    convert::scalar_input(value, &dtype, &mut self.bytes)
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        if values.is_empty() || values.iter().any(|value| value.is_null()) {
            return Err(atoms::invalid_expression());
        }
        if !source.eq_ignore_nullability(&dtype) {
            return Err(self.mismatch(op, source, dtype));
        }
        expr::in_list_of(input, dtype, values).map_err(|_| atoms::invalid_expression())
    }

    #[inline(never)]
    fn two<'t>(
        &mut self,
        op: Atom,
        first: Term<'t>,
        second: Term<'t>,
        depth: usize,
    ) -> Result<Expression, Atom> {
        if op == atoms::literal() {
            let dtype = convert::dtype(second)?;
            return convert::scalar_input(first, &dtype, &mut self.bytes).map(expr::lit);
        }
        if op == atoms::exclude() {
            return self.exclude(first, second, depth + 1);
        }
        if op == atoms::cast() {
            let lhs = self.lower(first, depth + 1)?;
            let source = self.type_of(&lhs)?;
            // Nulls stay null, so the result of casting a nullable column is nullable.
            let target = convert::dtype(second)?;
            let target = target.with_nullability(target.nullability() | source.nullability());
            if !exact_cast(&source, &target) && !float_cast(&source, &target) {
                self.detail
                    .borrow_mut()
                    .get_or_insert(Detail::Mismatch(op, source, target));
                return Err(atoms::invalid_cast());
            }
            return Ok(expr::cast(lhs, target));
        }
        if op == atoms::convert_time_zone() || op == atoms::replace_time_zone() {
            return self.time_zone(op, first, second, depth + 1);
        }
        if op == atoms::float_divide() {
            return self.float_divide(first, second, depth + 1);
        }
        if op == atoms::list_contains() {
            let lhs = self.lower(first, depth + 1)?;
            let DType::List(element, _) = self.type_of(&lhs)? else {
                return Err(atoms::type_mismatch());
            };
            let rhs = match untyped(second) {
                Some(value) => self.infer(op, value, &element)?,
                None => self.lower(second, depth + 1)?,
            };
            let value = self.type_of(&rhs)?;
            if !element.eq_ignore_nullability(&value) {
                return Err(self.mismatch(op, element.as_ref().clone(), value));
            }
            return self.checked(expr::list_contains(lhs, rhs));
        }
        if op == atoms::logical_and() || op == atoms::logical_or() {
            return self.junction(op, first, second, depth);
        }
        let (lhs, rhs) = self.operands(op, first, second, depth + 1)?;
        if op == atoms::coalesce() {
            self.same_type(op, &lhs, &rhs)?;
            // Upstream fill_null takes only a constant fill; a column fallback uses the
            // equivalent conditional.
            let literal = second
                .decode::<(Atom, Term, Term)>()
                .is_ok_and(|(tag, _, _)| tag == atoms::literal());
            return self.checked(if literal {
                expr::fill_null(lhs, rhs)
            } else {
                let required = self.type_of(&rhs)?;
                let chosen = expr::case_when(expr::not(expr::is_null(lhs.clone())), lhs, rhs);
                // A required fallback can never yield null; keep the result required.
                if required.is_nullable() {
                    chosen
                } else {
                    expr::cast(chosen, required)
                }
            });
        }
        if op == atoms::like() || op == atoms::ilike() || op == atoms::strpos() {
            for side in [&lhs, &rhs] {
                if !matches!(self.type_of(side)?, DType::Utf8(_)) {
                    return Err(atoms::type_mismatch());
                }
            }
            return self.checked(if op == atoms::like() {
                expr::like(lhs, rhs)
            } else if op == atoms::ilike() {
                expr::ilike(lhs, rhs)
            } else {
                expr::strpos(lhs, rhs)
            });
        }
        self.binary(op, lhs, rhs)
    }

    /// Joins a chain of conditions, however it is nested, as a balanced tree. A chain of many
    /// would otherwise be as deep as it is long. The order of the conditions stays.
    #[inline(never)]
    fn junction<'t>(
        &mut self,
        op: Atom,
        first: Term<'t>,
        second: Term<'t>,
        depth: usize,
    ) -> Result<Expression, Atom> {
        let mut conditions = Vec::new();
        let mut pending = vec![second, first];
        while let Some(term) = pending.pop() {
            match term.decode::<(Atom, Term, Term)>() {
                Ok((tag, first, second)) if tag == op => {
                    self.nodes = self
                        .nodes
                        .checked_sub(1)
                        .ok_or_else(atoms::resource_limit)?;
                    pending.extend([second, first]);
                }
                _ => conditions.push(term),
            }
        }
        // The levels of the tree count as those of any other expression.
        let depth = depth + conditions.len().next_power_of_two().trailing_zeros() as usize;
        let boolean = DType::Bool(Nullability::NonNullable);
        let mut level = conditions
            .into_iter()
            .map(|term| match untyped(term) {
                Some(value) => self.infer(op, value, &boolean),
                None => self.lower(term, depth),
            })
            .collect::<Result<Vec<_>, _>>()?;
        while level.len() > 1 {
            let mut above = Vec::with_capacity(level.len().div_ceil(2));
            let mut rest = level.into_iter();
            while let Some(left) = rest.next() {
                above.push(match rest.next() {
                    Some(right) => self.binary(op, left, right)?,
                    None => left,
                });
            }
            level = above;
        }
        level.pop().ok_or_else(atoms::invalid_expression)
    }

    /// Changes the zone of a timestamp, keeping its instant or its wall time.
    #[inline(never)]
    fn time_zone(
        &mut self,
        op: Atom,
        input: Term,
        zone: Term,
        depth: usize,
    ) -> Result<Expression, Atom> {
        let input = self.lower(input, depth)?;
        let zone: Option<String> = zone.decode().map_err(|_| atoms::invalid_expression())?;
        if zone.as_ref().is_some_and(|zone| zone.len() > 256) {
            return Err(atoms::resource_limit());
        }
        let Some(source_zone) = timestamp_zone(&self.type_of(&input)?) else {
            return Err(atoms::type_mismatch());
        };
        if op == atoms::convert_time_zone() {
            // Without a zone of its own, a timestamp names no instant to keep.
            let zone = zone
                .filter(|_| source_zone)
                .ok_or_else(atoms::type_mismatch)?;
            return self.checked(expr::convert_time_zone(input, zone));
        }
        let options = ReplaceTimeZoneOptions {
            time_zone: zone.map(Into::into),
            null_on_non_existent: false,
        };
        self.checked(expr::replace_time_zone(input, expr::lit("raise"), options))
    }

    /// Divides as Elixir's `/` does: both operands become `f64` first.
    #[inline(never)]
    fn float_divide(
        &mut self,
        first: Term,
        second: Term,
        depth: usize,
    ) -> Result<Expression, Atom> {
        let lhs = self.float_side(first, depth)?;
        let rhs = self.float_side(second, depth)?;
        self.checked(expr::numeric(NumericOperator::Div, lhs, rhs))
    }

    fn float_side(&mut self, term: Term, depth: usize) -> Result<Expression, Atom> {
        let op = atoms::float_divide();
        let float = DType::Primitive(PType::F64, Nullability::NonNullable);
        if let Some(value) = untyped(term) {
            return self.infer(op, value, &float);
        }
        let side = self.lower(term, depth)?;
        let source = self.type_of(&side)?;
        if !source.is_int() && !source.is_float() {
            return Err(self.mismatch(op, source, float));
        }
        let target = float.with_nullability(source.nullability());
        Ok(if source == target {
            side
        } else {
            expr::cast(side, target)
        })
    }

    #[inline(never)]
    fn one(&mut self, op: Atom, operand: Term, depth: usize) -> Result<Expression, Atom> {
        if op == atoms::upstream() {
            let bytes: rustler::Binary =
                operand.decode().map_err(|_| atoms::invalid_expression())?;
            return self.import(bytes.as_slice());
        }
        if op == atoms::path() {
            let len = operand
                .list_length()
                .map_err(|_| atoms::invalid_expression())?;
            if len == 0 || len + depth > MAX_EXPR_DEPTH {
                return Err(atoms::invalid_expression());
            }
            let fields: Vec<String> = operand.decode().map_err(|_| atoms::invalid_expression())?;
            if fields.iter().any(|field| field.len() > 4096) {
                return Err(atoms::resource_limit());
            }
            self.resolve(&fields)?;
            return Ok(fields
                .into_iter()
                .fold(expr::root(), |parent, field| expr::get_item(field, parent)));
        }
        if op == atoms::pack() {
            return self.pack(operand, depth + 1);
        }
        let input = self.lower(operand, depth + 1)?;
        if op == atoms::negate() {
            return Ok(expr::not(input));
        }
        if op == atoms::is_null() {
            return Ok(expr::is_null(input));
        }
        if op == atoms::is_valid() {
            return Ok(expr::not(expr::is_null(input)));
        }
        let source = self.type_of(&input)?;
        let unary = if op == atoms::lower() && matches!(source, DType::Utf8(_)) {
            expr::lower(input)
        } else if op == atoms::byte_length() && matches!(source, DType::Utf8(_) | DType::Binary(_))
        {
            expr::byte_length(input)
        } else if op == atoms::list_length() && matches!(source, DType::List(..)) {
            expr::list_length(input)
        } else if op == atoms::list_sum()
            && matches!(source, DType::List(..) | DType::FixedSizeList(..))
        {
            expr::list_sum(input)
        } else if op == atoms::is_nan() && source.is_float() {
            expr::is_nan(input)
        } else if op == atoms::timestamp_to_date() && timestamp_zone(&source).is_some() {
            expr::timestamp_to_date(input)
        } else if op == atoms::timestamp_to_time() && timestamp_zone(&source).is_some() {
            expr::timestamp_to_time(input)
        } else if [
            atoms::lower(),
            atoms::byte_length(),
            atoms::list_length(),
            atoms::list_sum(),
            atoms::is_nan(),
            atoms::timestamp_to_date(),
            atoms::timestamp_to_time(),
        ]
        .contains(&op)
        {
            return Err(atoms::type_mismatch());
        } else {
            return Err(atoms::invalid_expression());
        };
        self.checked(unary)
    }

    /// Decodes an upstream protobuf expression. Every function must be registered in the
    /// session (no foreign placeholders) and the tree must fit the remaining node budget.
    fn import(&mut self, bytes: &[u8]) -> Result<Expression, Atom> {
        use prost::Message;
        if bytes.len() > MAX_UPSTREAM_BYTES {
            return Err(atoms::resource_limit());
        }
        let proto =
            vortex::proto::expr::Expr::decode(bytes).map_err(|_| atoms::invalid_expression())?;
        let session = &crate::request::executor()?.session;
        let expression =
            Expression::from_proto(&proto, session).map_err(|_| atoms::invalid_expression())?;
        self.admit(&expression, session)?;
        self.guarded(expression)
    }

    fn admit(
        &mut self,
        expression: &Expression,
        session: &vortex::session::VortexSession,
    ) -> Result<(), Atom> {
        use vortex::array::scalar_fn::session::ScalarFnSessionExt;
        self.nodes = self
            .nodes
            .checked_sub(1)
            .ok_or_else(atoms::resource_limit)?;
        if let Some(function) = expression.as_scalar()
            && session
                .scalar_fns()
                .registry()
                .get(&function.id())
                .is_none()
        {
            return Err(atoms::unsupported_operation());
        }
        for child in expression.children() {
            self.admit(child, session)?;
        }
        Ok(())
    }

    /// Inserts the zero-divisor guard under every integer division of an imported tree, so
    /// imported and native expressions report the same error classes.
    fn guarded(&self, expression: Expression) -> Result<Expression, Atom> {
        use vortex::array::scalar_fn::builtin::numeric::Numeric;
        let Some(function) = expression.as_scalar().cloned() else {
            return Ok(expression);
        };
        let mut children = expression
            .children()
            .iter()
            .cloned()
            .map(|child| self.guarded(child))
            .collect::<Result<Vec<_>, _>>()?;
        if self.guard
            && expression.as_opt::<Numeric>() == Some(&NumericOperator::Div)
            && children.len() == 2
            && self.type_of(&children[1])?.is_int()
        {
            let divisor = children.pop().ok_or_else(atoms::internal)?;
            children.push(crate::guard::non_zero(divisor));
        }
        Expression::try_new(function, children).map_err(|_| atoms::invalid_expression())
    }

    fn same_type(&self, op: Atom, lhs: &Expression, rhs: &Expression) -> Result<(), Atom> {
        let (left, right) = (self.type_of(lhs)?, self.type_of(rhs)?);
        if left.eq_ignore_nullability(&right) {
            Ok(())
        } else {
            Err(self.mismatch(op, left, right))
        }
    }

    /// Accepts an upstream function only when it types against the scope.
    fn checked(&self, expression: Expression) -> Result<Expression, Atom> {
        self.type_of(&expression)
            .map(|_| expression)
            .map_err(|_| atoms::type_mismatch())
    }

    fn type_of(&self, expression: &Expression) -> Result<DType, Atom> {
        expression
            .return_dtype(self.scope)
            .map_err(|_| atoms::invalid_expression())
    }

    fn binary(&self, op: Atom, lhs: Expression, rhs: Expression) -> Result<Expression, Atom> {
        let left = self.type_of(&lhs)?;
        let right = self.type_of(&rhs)?;
        if !left.eq_ignore_nullability(&right) {
            return Err(self.mismatch(op, left, right));
        }
        let operations: [(Atom, BinaryBuilder); 8] = [
            (atoms::eq(), expr::eq),
            (atoms::neq(), expr::not_eq),
            (atoms::gt(), expr::gt),
            (atoms::gte(), expr::gt_eq),
            (atoms::lt(), expr::lt),
            (atoms::lte(), expr::lt_eq),
            (atoms::logical_and(), expr::and),
            (atoms::logical_or(), expr::or),
        ];
        for (tag, function) in operations {
            if op == tag {
                return self.checked(function(lhs, rhs));
            }
        }
        for (tag, operator) in [
            (atoms::add(), NumericOperator::Add),
            (atoms::subtract(), NumericOperator::Sub),
            (atoms::multiply(), NumericOperator::Mul),
            (atoms::divide(), NumericOperator::Div),
        ] {
            if op == tag {
                // Float division follows IEEE-754, so a zero divisor gives an infinity or NaN.
                if op == atoms::divide() && !left.is_int() && !left.is_float() {
                    return Err(atoms::unsupported_operation());
                }
                if op == atoms::divide()
                    && self.guard
                    && matches!(left, DType::Primitive(PType::I64, _))
                    && let Some(divisor) = rhs.as_opt::<Literal>()
                    && let Some(divisor @ 2..) = divisor
                        .as_primitive_opt()
                        .and_then(|divisor| divisor.typed_value::<i64>())
                {
                    return self.checked(Function::Divide(divisor).call([lhs]));
                }
                if op == atoms::divide() && left.is_int() && self.guard {
                    return self.checked(expr::numeric(operator, lhs, crate::guard::non_zero(rhs)));
                }
                return self.checked(expr::numeric(operator, lhs, rhs));
            }
        }
        Err(atoms::invalid_expression())
    }
}

/// Whether a timestamp has a time zone, or `None` for other types.
fn timestamp_zone(dtype: &DType) -> Option<bool> {
    let DType::Extension(ext) = dtype else {
        return None;
    };
    match ext.metadata_opt::<AnyTemporal>() {
        Some(TemporalMetadata::Timestamp(_, zone)) => Some(zone.is_some()),
        _ => None,
    }
}

/// The value of a literal without a dtype of its own.
fn untyped(term: Term) -> Option<Term> {
    let (tag, value, dtype) = term.decode::<(Atom, Term, Term)>().ok()?;
    let infer = tag == atoms::literal()
        && dtype
            .decode::<Atom>()
            .is_ok_and(|dtype| dtype == atoms::infer());
    infer.then_some(value)
}

/// Integers convert to `f64` as in Elixir: exactly up to 2^53 and to the nearest float beyond.
fn float_cast(source: &DType, target: &DType) -> bool {
    source.is_int() && matches!(target, DType::Primitive(PType::F64, _))
}

fn exact_cast(source: &DType, target: &DType) -> bool {
    if source.is_nullable() && !target.is_nullable() {
        return false;
    }
    if source == target || &source.as_nullable() == target {
        return true;
    }
    let (DType::Primitive(source, _), DType::Primitive(target, _)) = (source, target) else {
        return false;
    };
    let wider = source.byte_width() < target.byte_width();
    wider
        && ((source.is_signed_int() && target.is_signed_int())
            || (source.is_unsigned_int() && (target.is_unsigned_int() || target.is_signed_int()))
            || matches!(
                (source, target),
                (PType::F16, PType::F32 | PType::F64) | (PType::F32, PType::F64)
            ))
}
