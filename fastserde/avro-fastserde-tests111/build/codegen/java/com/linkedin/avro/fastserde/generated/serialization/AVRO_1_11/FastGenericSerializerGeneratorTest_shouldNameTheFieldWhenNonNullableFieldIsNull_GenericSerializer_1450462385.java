
package com.linkedin.avro.fastserde.generated.serialization.AVRO_1_11;

import java.io.IOException;
import com.linkedin.avro.fastserde.FastSerializer;
import com.linkedin.avro.fastserde.customized.DatumWriterCustomization;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.io.Encoder;
import org.apache.avro.util.Utf8;

public class FastGenericSerializerGeneratorTest_shouldNameTheFieldWhenNonNullableFieldIsNull_GenericSerializer_1450462385
    implements FastSerializer<IndexedRecord>
{


    public void serialize(IndexedRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        serializeFastGenericSerializerGeneratorTest_shouldNameTheFieldWhenNonNullableFieldIsNull0(data, (encoder), (customization));
    }

    @SuppressWarnings("unchecked")
    public void serializeFastGenericSerializerGeneratorTest_shouldNameTheFieldWhenNonNullableFieldIsNull0(IndexedRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        if (data.get(0) == null) {
            throw new NullPointerException("null value for (non-nullable) int field 'testInt' of record FastGenericSerializerGeneratorTest_shouldNameTheFieldWhenNonNullableFieldIsNull");
        }
        (encoder).writeInt(((Integer) data.get(0)));
        serialize_FastGenericSerializerGeneratorTest_shouldNameTheFieldWhenNonNullableFieldIsNull0(data, (encoder), (customization));
    }

    @SuppressWarnings("unchecked")
    private void serialize_FastGenericSerializerGeneratorTest_shouldNameTheFieldWhenNonNullableFieldIsNull0(IndexedRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        if (data.get(1) == null) {
            throw new NullPointerException("null value for (non-nullable) string field 'testString' of record FastGenericSerializerGeneratorTest_shouldNameTheFieldWhenNonNullableFieldIsNull");
        }
        if (((CharSequence) data.get(1)) instanceof Utf8) {
            (encoder).writeString(((Utf8)((CharSequence) data.get(1))));
        } else {
            (encoder).writeString(((CharSequence) data.get(1)).toString());
        }
    }

}
