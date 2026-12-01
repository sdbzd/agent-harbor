



impl crate::Router {
    /// Refresh free models for a provider.
    pub async fn refresh_free_models(&self, request_id: &str) {
        if !self.config.load().routing.auto_discover {
            return;
        }

        for provider_name in &self.config.load().fallback {
            if !self.providers.contains_key(provider_name) {
                continue;
            }

            let provider = match self.providers.get(provider_name) {
                Some(p) => p,
                None => continue,
            };

            // Get free keys for this provider
            let free_keys = self.keyhub.free_candidate_infos(provider_name, "");
            for candidate in free_keys {
                if candidate.key.is_empty() {
                    continue;
                }
                let api_key = &candidate.key;

                // Reserve the key
                let reserved = self.keyhub.reserve_key(provider_name, api_key);
                if !reserved {
                    continue;
                }

                // List models
                let account_id = self.keyhub.key_account_id(provider_name, &api_key);
                match provider.list_models(&api_key, account_id.as_deref()).await {
                    Ok(models) => {
                        // Update key models
                        self.keyhub.update_models(provider_name, &api_key, models.clone());

                        // Report success
                        self.keyhub
                            .report_reserved_success(provider_name, &api_key, None, None);

                        // Newly discovered models are counted, not disabled. `disabled_models`
                        // is no longer a control — the release list decides what is served —
                        // so writing to it only grew an inert set that implied otherwise.
                        let newly_discovered = self
                            .keyhub
                            .newly_discovered_provider_models(provider_name, &models);

                        tracing::info!(
                            request_id,
                            provider = %provider_name,
                            models_found = models.len(),
                            new_models = newly_discovered.len(),
                            "Free model discovery completed"
                        );
                    }
                    Err(error) => {
                        self.keyhub
                            .report_gateway_error(provider_name, &api_key, &error);
                        tracing::warn!(
                            request_id,
                            provider = %provider_name,
                            error = %error,
                            "Free model discovery failed"
                        );
                    }
                }
            }
        }
    }
}