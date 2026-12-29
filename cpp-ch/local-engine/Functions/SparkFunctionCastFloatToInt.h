/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#pragma once

#include <cmath>
#include <limits>
#include <type_traits>
#include <Columns/ColumnVector.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Native.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Common/NaNUtils.h>

namespace DB
{
namespace ErrorCodes
{
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int TYPE_MISMATCH;
}
}

namespace local_engine
{

template <is_integer T, typename Name>
class SparkFunctionCastFloatToInt : public DB::IFunction
{
    /// The JVM converts to Int32 before narrowing to byte or short.
    using CastType = std::conditional_t<(sizeof(T) < sizeof(Int32)), Int32, T>;

public:
    static constexpr auto name = Name::name;
    static DB::FunctionPtr create(DB::ContextPtr) { return std::make_shared<SparkFunctionCastFloatToInt>(); }

    SparkFunctionCastFloatToInt() = default;
    ~SparkFunctionCastFloatToInt() override = default;

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 1; }
    bool useDefaultImplementationForConstants() const override { return true; }
    bool isSuitableForShortCircuitArgumentsExecution(const DB::DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    DB::DataTypePtr getReturnTypeImpl(const DB::DataTypes & arguments) const override
    {
        if (arguments.size() != 1)
            throw DB::Exception(DB::ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {}'s arguments number must be 1", name);

        if (!DB::WhichDataType(arguments[0]).isNativeFloat())
            throw DB::Exception(DB::ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Function {}'s 1st argument must be float type", name);

        /// ClickHouse propagates nullable input through its default NULL handling.
        return std::make_shared<const DB::DataTypeNumber<T>>();
    }

    DB::ColumnPtr executeImpl(const DB::ColumnsWithTypeAndName & arguments, const DB::DataTypePtr &, size_t input_rows_count) const override
    {
        auto res_col = DB::ColumnVector<T>::create(input_rows_count);
        const auto & src = arguments[0];
        if (src.type->getTypeId() == DB::TypeIndex::Float32)
            executeInternal<Float32>(src.column, res_col->getData());
        else
            executeInternal<Float64>(src.column, res_col->getData());
        return res_col;
    }

    MULTITARGET_FUNCTION_AVX2_SSE42(
        MULTITARGET_FUNCTION_HEADER(template <typename F> static void NO_INLINE),
        vectorImpl,
        MULTITARGET_FUNCTION_BODY((const DB::PaddedPODArray<F> & src_data, DB::PaddedPODArray<T> & data) {
            /// Use the exact exclusive upper bound even when the largest integer rounds up in F.
            const auto limit = std::ldexp(F(1), std::numeric_limits<CastType>::digits);
            for (size_t i = 0; i < src_data.size(); ++i)
            {
                const F v = src_data[i];
                if (isNaN(v))
                    data[i] = 0;
                else if (v >= limit)
                    data[i] = static_cast<T>(std::numeric_limits<CastType>::max());
                else if (v <= -limit)
                    data[i] = static_cast<T>(std::numeric_limits<CastType>::min());
                else
                    data[i] = static_cast<T>(static_cast<CastType>(v));
            }
        }))

    template <typename F>
    static void NO_INLINE executeInternal(const DB::ColumnPtr & src, DB::PaddedPODArray<T> & data)
    {
        const auto & src_data = assert_cast<const DB::ColumnVector<F> &>(*src).getData();
#if USE_MULTITARGET_CODE
        if (isArchSupported(DB::TargetArch::AVX2))
            return vectorImplAVX2(src_data, data);

        if (isArchSupported(DB::TargetArch::SSE42))
            return vectorImplSSE42(src_data, data);
#endif
        vectorImpl(src_data, data);
    }

#if USE_EMBEDDED_COMPILER
    bool isCompilableImpl(const DB::DataTypes & types, const DB::DataTypePtr & result_type) const override
    {
        if (types.size() != 1)
            return false;

        if (!canBeNativeType(types[0]) || !canBeNativeType(result_type))
            return false;

        return true;
    }


    llvm::Value *
    compileImpl(llvm::IRBuilderBase & builder, const DB::ValuesWithType & arguments, const DB::DataTypePtr & result_type) const override
    {
        auto * src = arguments[0].value;
        auto * cast_type = DB::toNativeType<CastType>(builder);
        /// fptosi.sat maps NaN to zero and saturates overflow, including infinities.
        auto * converted = builder.CreateIntrinsic(llvm::Intrinsic::fptosi_sat, {cast_type, src->getType()}, {src});
        if constexpr (sizeof(T) < sizeof(CastType))
            return builder.CreateTrunc(converted, DB::toNativeType(builder, result_type));
        return converted;
    }
#endif // USE_EMBEDDED_COMPILER
};

}
