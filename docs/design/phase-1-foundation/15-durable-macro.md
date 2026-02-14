# Task 15: #[durable] Proc Macro

**Phase**: 1 - Foundation
**Depends on**: 09 (Ctx type), 11 (Engine lifecycle)
**Blocks**: 16 (Integration tests)
**Estimated size**: Medium PR

---

## Objective

Implement the `#[durable]` proc macro that transforms a workflow function for registration with the engine.

## What to Implement

### `ferrite-macros/src/lib.rs`

#### What the Macro Does

The macro is **intentionally minimal**. It does NOT transform the async body. It:

1. Validates the function signature
2. Generates a registration-compatible wrapper
3. Optionally generates `inventory` registration metadata

#### Input

```rust
#[durable]
async fn process_order(ctx: &Ctx, order: Order) -> Result<Receipt> {
    let validated = ctx.run("validate", || validate(order.clone())).await?;
    let payment = ctx.run("pay", || charge(validated.total)).await?;
    Ok(Receipt { payment })
}
```

#### Output

```rust
fn process_order(
    ctx: &Ctx,
    order: Order,
) -> impl Future<Output = Result<Receipt>> + Send + '_ {
    async move {
        let validated = ctx.run("validate", || validate(order.clone())).await?;
        let payment = ctx.run("pay", || charge(validated.total)).await?;
        Ok(Receipt { payment })
    }
}
```

The key transformation: strip the `async` keyword and return `impl Future` with the body wrapped in `async move { ... }`. This makes the function compatible with the engine's registration pattern.

#### Compile-Time Validation

The macro validates:

1. **Function must be `async`**: Error if not.
2. **First parameter must be `&Ctx`**: Error with helpful message if missing.
3. **Return type must be `Result<T>`**: Warning if it looks wrong (best-effort check).

```rust
#[proc_macro_attribute]
pub fn durable(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as ItemFn);

    // Validate: must be async
    if input.sig.asyncness.is_none() {
        return syn::Error::new_spanned(
            &input.sig.fn_token,
            "#[durable] functions must be async"
        ).to_compile_error().into();
    }

    // Validate: first param must be &Ctx
    if let Some(first_param) = input.sig.inputs.first() {
        // Check if it's &Ctx (best-effort type checking)
        match first_param {
            FnArg::Typed(pat_type) => {
                // Check the type is a reference to Ctx
                // (simplified: just check it's a reference)
            }
            FnArg::Receiver(_) => {
                return syn::Error::new_spanned(
                    first_param,
                    "#[durable] functions cannot have a self receiver"
                ).to_compile_error().into();
            }
        }
    } else {
        return syn::Error::new_spanned(
            &input.sig,
            "#[durable] functions must have &Ctx as their first parameter"
        ).to_compile_error().into();
    }

    // Transform: remove async, wrap body in async move
    let vis = &input.vis;
    let sig = &input.sig;
    let body = &input.block;
    let attrs = &input.attrs;

    let mut new_sig = sig.clone();
    new_sig.asyncness = None;

    // Build the output type
    let output = &sig.output;

    let expanded = quote! {
        #(#attrs)*
        #vis #new_sig -> impl ::core::future::Future<Output = #output_type> + Send + '_ {
            async move #body
        }
    };

    expanded.into()
}
```

### Design Notes

1. **No body transformation**: The function body runs as-is. All the heavy lifting (journal replay, step counting) is done by `Ctx` at runtime. This keeps the macro simple and debuggable.

2. **No `inventory` registration in Phase 1**: Manual `engine.register()` is sufficient. Auto-registration via `inventory::submit!` can be added later as an enhancement.

3. **`impl Future` return type**: This is more efficient than `Box<dyn Future>` -- no heap allocation. The compiler generates a concrete type.

4. **`Send + '_` bounds**: Required because the future may run on any tokio worker thread. The `'_` lifetime ties to the `&Ctx` borrow.

### Error Messages

The macro should produce clear error messages:

```
error: #[durable] functions must be async
 --> src/main.rs:5:1
  |
5 | fn process_order(ctx: &Ctx, order: Order) -> Result<Receipt> {
  | ^^

error: #[durable] functions must have &Ctx as their first parameter
 --> src/main.rs:5:1
  |
5 | async fn process_order(order: Order) -> Result<Receipt> {
  | ^^^^^
```

## Acceptance Criteria

- [ ] `#[durable]` compiles on a valid async function with `&Ctx` first param
- [ ] Strips `async`, wraps body in `async move { ... }`
- [ ] Returns `impl Future<Output = ...> + Send + '_`
- [ ] Error on non-async function
- [ ] Error on missing `&Ctx` first parameter
- [ ] Error on `self` receiver
- [ ] The transformed function is compatible with `engine.register()`
- [ ] Test: compile test with valid function
- [ ] Test: compile-fail test with non-async function
- [ ] Test: compile-fail test with missing Ctx parameter
- [ ] Test: end-to-end: `#[durable]` function registered and executed by engine
