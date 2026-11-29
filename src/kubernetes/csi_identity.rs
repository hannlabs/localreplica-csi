use super::driver::Driver;
use crate::csi::*;
use tonic::{Request, Response, Status};

#[tonic::async_trait]
impl identity_server::Identity for Driver {
    async fn get_plugin_info(
        &self,
        _request: Request<GetPluginInfoRequest>,
    ) -> Result<Response<GetPluginInfoResponse>, Status> {
        super::driver::response(GetPluginInfoResponse {
            name: crate::cluster::DRIVER.into(),
            vendor_version: env!("CARGO_PKG_VERSION").into(),
            manifest: Default::default(),
        })
    }
    async fn get_plugin_capabilities(
        &self,
        _request: Request<GetPluginCapabilitiesRequest>,
    ) -> Result<Response<GetPluginCapabilitiesResponse>, Status> {
        {
            use plugin_capability::{Service, Type, service};
            let mut capabilities = vec![PluginCapability {
                r#type: Some(Type::Service(Service {
                    r#type: service::Type::VolumeAccessibilityConstraints as i32,
                })),
            }];
            if self.controller {
                capabilities.push(PluginCapability {
                    r#type: Some(Type::Service(Service {
                        r#type: service::Type::ControllerService as i32,
                    })),
                });
            }
            super::driver::response(GetPluginCapabilitiesResponse { capabilities })
        }
    }
    async fn probe(
        &self,
        _request: Request<ProbeRequest>,
    ) -> Result<Response<ProbeResponse>, Status> {
        crate::driver::response(ProbeResponse { ready: Some(true) })
    }
}
