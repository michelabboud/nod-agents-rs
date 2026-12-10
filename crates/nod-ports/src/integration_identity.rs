//! Integration identity checkpoint port (port of upstream
//! `src/ports/integration-identity.ts`): persists the expected
//! public key so a changed identity is detected across restarts.

#[async_trait::async_trait]
pub trait IntegrationIdentityCheckpoint: Send + Sync {
    async fn read(&self) -> Result<Option<String>, String>;
    async fn commit(&self, public_key: &str) -> Result<(), String>;
}
