//! gRPC client implementation wrapping [`ResourceGroupManagementServiceClient`].

use std::num::NonZeroUsize;

use spider_core::types::id::ResourceGroupId;
use spider_core::types::resource_group::ExternalResourceGroupCredentials;
use spider_proto_rust::storage::ResourceGroupManagementServiceClient;
use spider_proto_rust::storage::{self};
use spider_utils::grpc::client::ConnectionPool;
use spider_utils::grpc::retry::RetryConfig;
use spider_utils::grpc::retry::call_with_retry;
use tonic::Code;
use tonic::Status;
use tonic::transport::Channel;
use tonic::transport::Endpoint;

use crate::error::ClientError;
use crate::error::to_transport_error;

/// gRPC client for the storage server's resource-group-management service.
#[derive(Debug, Clone)]
pub struct ResourceGroupManagementClient {
    connection_pool: ConnectionPool<ResourceGroupManagementServiceClient<Channel>>,
    retry_config: RetryConfig,
}

impl ResourceGroupManagementClient {
    /// Connects a pool of `pool_size` connections to the resource-group-management gRPC endpoint.
    ///
    /// # Returns
    ///
    /// A new [`ResourceGroupManagementClient`] connected to `endpoint` on success.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`ConnectionPool::connect`]'s errors, as [`ClientError::Transport`], if tonic cannot
    ///   create or connect to the endpoint.
    pub async fn connect(
        endpoint: Endpoint,
        pool_size: NonZeroUsize,
        retry_config: RetryConfig,
    ) -> Result<Self, ClientError> {
        let connection_pool = ConnectionPool::connect(
            endpoint,
            pool_size,
            ResourceGroupManagementServiceClient::new,
        )
        .await
        .map_err(to_transport_error)?;

        Ok(Self {
            connection_pool,
            retry_config,
        })
    }

    /// Registers an external resource group and returns its server-assigned id.
    ///
    /// # Returns
    ///
    /// The [`ResourceGroupId`] the storage server assigned to the registered resource group on
    /// success.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`call_with_retry`]'s errors, mapped by their gRPC status code into
    ///   [`ClientError::InvalidArgument`], [`ClientError::Unauthenticated`],
    ///   [`ClientError::ResourceGroupAlreadyExists`], [`ClientError::Transport`] or
    ///   [`ClientError::Server`].
    /// * [`ResourceGroupManagementServiceClient::add_resource_group`]'s errors, mapped by their
    ///   gRPC status code into [`ClientError::InvalidArgument`], [`ClientError::Unauthenticated`],
    ///   [`ClientError::ResourceGroupAlreadyExists`], [`ClientError::Transport`] or
    ///   [`ClientError::Server`].
    pub async fn add_resource_group(
        &self,
        credentials: ExternalResourceGroupCredentials,
    ) -> Result<ResourceGroupId, ClientError> {
        let pool = self.connection_pool.clone();
        let response = call_with_retry(self.retry_config, move || {
            let mut client = pool.get_client();
            let request = storage::AddResourceGroupRequest {
                credentials: Some((&credentials).into()),
            };
            async move { client.add_resource_group(request).await }
        })
        .await
        .map_err(|status| resource_group_status_to_error(&status))?
        .into_inner();

        Ok(ResourceGroupId::from(response.resource_group_id))
    }

    /// Registers an external resource group, or verifies the existing registration if one already
    /// exists.
    ///
    /// # Returns
    ///
    /// The [`ResourceGroupId`] the storage server assigned to the resource group on success.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`call_with_retry`]'s errors, mapped by their gRPC status code into
    ///   [`ClientError::InvalidArgument`], [`ClientError::Unauthenticated`],
    ///   [`ClientError::ResourceGroupAlreadyExists`], [`ClientError::Transport`] or
    ///   [`ClientError::Server`].
    /// * [`ResourceGroupManagementServiceClient::add_or_verify_resource_group`]'s errors, mapped by
    ///   their gRPC status code into [`ClientError::InvalidArgument`],
    ///   [`ClientError::Unauthenticated`], [`ClientError::ResourceGroupAlreadyExists`],
    ///   [`ClientError::Transport`] or [`ClientError::Server`].
    pub async fn add_or_verify_resource_group(
        &self,
        credentials: ExternalResourceGroupCredentials,
    ) -> Result<ResourceGroupId, ClientError> {
        let pool = self.connection_pool.clone();
        let response = call_with_retry(self.retry_config, move || {
            let mut client = pool.get_client();
            let request = storage::AddResourceGroupRequest {
                credentials: Some((&credentials).into()),
            };
            async move { client.add_or_verify_resource_group(request).await }
        })
        .await
        .map_err(|status| resource_group_status_to_error(&status))?
        .into_inner();

        Ok(ResourceGroupId::from(response.resource_group_id))
    }

    /// Verifies a resource group's password.
    ///
    /// # Returns
    ///
    /// `Ok(())` on success — the storage server's response is empty, so success is implicit.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`call_with_retry`]'s errors, mapped by their gRPC status code into
    ///   [`ClientError::InvalidArgument`], [`ClientError::Unauthenticated`],
    ///   [`ClientError::ResourceGroupAlreadyExists`], [`ClientError::Transport`] or
    ///   [`ClientError::Server`].
    /// * [`ResourceGroupManagementServiceClient::verify_resource_group`]'s errors, mapped by their
    ///   gRPC status code into [`ClientError::InvalidArgument`], [`ClientError::Unauthenticated`],
    ///   [`ClientError::ResourceGroupAlreadyExists`], [`ClientError::Transport`] or
    ///   [`ClientError::Server`].
    pub async fn verify_resource_group(
        &self,
        resource_group_id: ResourceGroupId,
        password: Vec<u8>,
    ) -> Result<(), ClientError> {
        let pool = self.connection_pool.clone();
        call_with_retry(self.retry_config, move || {
            let mut client = pool.get_client();
            let request = storage::VerifyResourceGroupRequest {
                resource_group_id: resource_group_id.get(),
                password: password.clone(),
            };
            async move { client.verify_resource_group(request).await }
        })
        .await
        .map_err(|status| resource_group_status_to_error(&status))?;
        Ok(())
    }
}

/// Maps a resource-group-management gRPC [`Status`] to a [`ClientError`].
///
/// # Returns
///
/// The [`ClientError`] for `status`'s code:
///
/// * [`ClientError::InvalidArgument`] for `INVALID_ARGUMENT`.
/// * [`ClientError::Unauthenticated`] for `UNAUTHENTICATED` (an unknown or unauthorized resource
///   group, or an invalid password).
/// * [`ClientError::ResourceGroupAlreadyExists`] for `ALREADY_EXISTS` (a duplicate external
///   resource group ID).
/// * [`ClientError::Transport`] for `UNAVAILABLE` (an unestablished connection or an unavailable
///   server).
/// * [`ClientError::Server`] for any other code, including `UNKNOWN`, which tonic uses for a
///   client-side transport failure such as a dropped connection.
fn resource_group_status_to_error(status: &Status) -> ClientError {
    match status.code() {
        Code::InvalidArgument => ClientError::InvalidArgument(status.message().to_owned()),
        Code::Unauthenticated => ClientError::Unauthenticated(status.message().to_owned()),
        Code::AlreadyExists => ClientError::ResourceGroupAlreadyExists,
        Code::Unavailable => ClientError::Transport(status.message().to_owned()),
        _ => ClientError::Server(status.message().to_owned()),
    }
}
