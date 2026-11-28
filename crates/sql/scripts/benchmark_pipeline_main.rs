fn main() {
    static_connectors::server::server_main(|config| {
        let (runtime, catalog) =
            sql_pipeline::circuit(config).map_err(static_connectors::ControllerError::dbsp_error)?;
        Ok((runtime, Box::new(catalog)))
    })
    .unwrap_or_else(|error| {
        eprintln!("{error}");
        std::process::exit(1);
    });
}
