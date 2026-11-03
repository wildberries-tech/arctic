use proc_macro::TokenStream;
use quote::quote;
use syn::{ItemFn, parse_macro_input};

/// Runs an async test in a new runtime.
///
/// The async body's output is returned to the standard test harness and must
/// implement [`std::process::Termination`], just like a synchronous test.
/// Runtime construction or execution errors panic instead of passing the test.
#[proc_macro_attribute]
pub fn test(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as ItemFn);
    let fn_name = &input.sig.ident;
    let fn_vis = &input.vis;
    let fn_attrs = &input.attrs;
    let fn_body = &input.block;
    let fn_inputs = &input.sig.inputs;
    let fn_output = &input.sig.output;

    if input.sig.asyncness.is_none() {
        return syn::Error::new_spanned(&input.sig.ident, "expected an async function")
            .to_compile_error()
            .into();
    }

    if !fn_inputs.is_empty() {
        return syn::Error::new_spanned(
            &input.sig.inputs,
            "arctic_rt::test does not support arguments",
        )
        .to_compile_error()
        .into();
    }

    let expanded = quote! {
        #[test]
        #(#fn_attrs)*
        #fn_vis fn #fn_name() #fn_output {
            async fn body() #fn_output {
                #fn_body
            }

            let rt = ::arctic_rt::Runtime::builder()
                .build()
                .expect("failed to build runtime");

            rt.block_on(body()).expect("failed to run async test")
        }
    };

    TokenStream::from(expanded)
}
