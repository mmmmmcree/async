#pragma once

#include <async/config/macros.h>

#include <concepts>
#include <type_traits>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <typename Enum>
concept enum_flags_c = std::is_scoped_enum_v<Enum> and std::unsigned_integral<std::underlying_type_t<Enum>>;

template <enum_flags_c Enum>
class EnumFlags
{
public:
    using enum_t = Enum;
    using underlying_t = std::underlying_type_t<Enum>;
public:
    constexpr ~EnumFlags() noexcept = default;
    constexpr EnumFlags() noexcept = default;
    constexpr EnumFlags(Enum flag) noexcept : m_bits(std::to_underlying(flag)) {}
    template <std::same_as<Enum>... Flags>
    requires (sizeof...(Flags) >= 1)
    constexpr EnumFlags(Enum first, Flags... rest) noexcept :
        m_bits(static_cast<underlying_t>((std::to_underlying(first) | ... | std::to_underlying(rest)))) {}
    explicit constexpr EnumFlags(underlying_t bits) noexcept : m_bits(bits) {}
    constexpr EnumFlags(const EnumFlags &) noexcept = default;
    constexpr EnumFlags(EnumFlags &&) noexcept = default;
    constexpr EnumFlags & operator=(const EnumFlags &) noexcept = default;
    constexpr EnumFlags & operator=(EnumFlags &&) noexcept = default;
public:
    constexpr bool test(Enum flag) const noexcept { return (m_bits & std::to_underlying(flag)) != 0; }
    constexpr bool hasAll(EnumFlags mask) const noexcept { return (m_bits & mask.m_bits) == mask.m_bits; }
    constexpr bool hasAny(EnumFlags mask) const noexcept { return (m_bits & mask.m_bits) != 0; }
    constexpr bool isEmpty() const noexcept { return m_bits == 0; }
    constexpr underlying_t value() const noexcept { return m_bits; }
    constexpr void set(EnumFlags mask) noexcept { m_bits = static_cast<underlying_t>(m_bits | mask.m_bits); }
    constexpr void set(EnumFlags mask, bool enabled) noexcept
    {
        if (enabled) { this->set(mask); }
        else { this->reset(mask); }
    }
    constexpr void reset(EnumFlags mask) noexcept { m_bits = static_cast<underlying_t>(m_bits & ~mask.m_bits); }
    constexpr void reset() noexcept { m_bits = 0; }
    constexpr void flip(EnumFlags mask) noexcept { m_bits = static_cast<underlying_t>(m_bits ^ mask.m_bits); }
    explicit constexpr operator bool() const noexcept { return m_bits != 0; }
public:
    constexpr EnumFlags & operator|=(EnumFlags other) noexcept { this->set(other); return *this; }
    constexpr EnumFlags & operator&=(EnumFlags other) noexcept
    { m_bits = static_cast<underlying_t>(m_bits & other.m_bits); return *this; }
    constexpr EnumFlags & operator^=(EnumFlags other) noexcept { this->flip(other); return *this; }
    friend constexpr EnumFlags operator|(EnumFlags lhs, EnumFlags rhs) noexcept
    { return EnumFlags {static_cast<underlying_t>(lhs.m_bits | rhs.m_bits)}; }
    friend constexpr EnumFlags operator&(EnumFlags lhs, EnumFlags rhs) noexcept
    { return EnumFlags {static_cast<underlying_t>(lhs.m_bits & rhs.m_bits)}; }
    friend constexpr EnumFlags operator^(EnumFlags lhs, EnumFlags rhs) noexcept
    { return EnumFlags {static_cast<underlying_t>(lhs.m_bits ^ rhs.m_bits)}; }
    friend constexpr EnumFlags operator~(EnumFlags flags) noexcept
    { return EnumFlags {static_cast<underlying_t>(~flags.m_bits)}; }
    friend constexpr bool operator==(EnumFlags, EnumFlags) noexcept = default;
private:
    underlying_t m_bits = 0;
};

template <enum_flags_c Enum, std::same_as<Enum>... Flags>
EnumFlags(Enum, Flags...) -> EnumFlags<Enum>;

} // namespace lcf::async
