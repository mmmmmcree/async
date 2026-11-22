#pragma once

#include <async/config/macros.h>
#include <async/core/service/AnyServiceRef.h>
#include <async/core/service/declarations/enums.h>

LCF_ASYNC_EXPORT
namespace lcf::async {

struct ServiceRegistration
{
    AnyServiceRef m_service;
    ServiceExecution m_execution = ServiceExecution::eOwner;
};

} // namespace lcf::async
