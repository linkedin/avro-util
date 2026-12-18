
package com.linkedin.avro.fastserde.generated.serialization.AVRO_1_11;

import java.io.IOException;
import java.nio.ByteBuffer;
import com.linkedin.avro.fastserde.FastSerializer;
import com.linkedin.avro.fastserde.customized.DatumWriterCustomization;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.io.Encoder;
import org.apache.avro.util.Utf8;

public class FastGenericSerializerGeneratorTest_shouldWritePrimitives_GenericSerializer_538850553
    implements FastSerializer<IndexedRecord>
{


    public void serialize(IndexedRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        serializeFastGenericSerializerGeneratorTest_shouldWritePrimitives0(data, (encoder), (customization));
    }

    @SuppressWarnings("unchecked")
    public void serializeFastGenericSerializerGeneratorTest_shouldWritePrimitives0(IndexedRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        if (data.get(0) == null) {
            throw new NullPointerException("null value for (non-nullable) int field 'testInt' of record FastGenericSerializerGeneratorTest_shouldWritePrimitives");
        }
        (encoder).writeInt(((Integer) data.get(0)));
        serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives0(data, (encoder), (customization));
        serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives1(data, (encoder), (customization));
        serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives2(data, (encoder), (customization));
        serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives3(data, (encoder), (customization));
        serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives4(data, (encoder), (customization));
        serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives5(data, (encoder), (customization));
        serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives6(data, (encoder), (customization));
    }

    @SuppressWarnings("unchecked")
    private void serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives0(IndexedRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        Integer testIntUnion0 = ((Integer) data.get(1));
        if (testIntUnion0 == null) {
            (encoder).writeIndex(0);
            (encoder).writeNull();
        } else {
            (encoder).writeIndex(1);
            (encoder).writeInt(((Integer) testIntUnion0));
        }
        Integer testFlippedIntUnion0 = ((Integer) data.get(2));
        if (testFlippedIntUnion0 == null) {
            (encoder).writeIndex(1);
            (encoder).writeNull();
        } else {
            (encoder).writeIndex(0);
            (encoder).writeInt(((Integer) testFlippedIntUnion0));
        }
    }

    @SuppressWarnings("unchecked")
    private void serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives1(IndexedRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        if (data.get(3) == null) {
            throw new NullPointerException("null value for (non-nullable) string field 'testString' of record FastGenericSerializerGeneratorTest_shouldWritePrimitives");
        }
        if (((CharSequence) data.get(3)) instanceof Utf8) {
            (encoder).writeString(((Utf8)((CharSequence) data.get(3))));
        } else {
            (encoder).writeString(((CharSequence) data.get(3)).toString());
        }
        CharSequence testStringUnion0 = ((CharSequence) data.get(4));
        if (testStringUnion0 == null) {
            (encoder).writeIndex(0);
            (encoder).writeNull();
        } else {
            (encoder).writeIndex(1);
            if (((CharSequence) testStringUnion0) instanceof Utf8) {
                (encoder).writeString(((Utf8)((CharSequence) testStringUnion0)));
            } else {
                (encoder).writeString(((CharSequence) testStringUnion0).toString());
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives2(IndexedRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        if (data.get(5) == null) {
            throw new NullPointerException("null value for (non-nullable) long field 'testLong' of record FastGenericSerializerGeneratorTest_shouldWritePrimitives");
        }
        (encoder).writeLong(((Long) data.get(5)));
        Long testLongUnion0 = ((Long) data.get(6));
        if (testLongUnion0 == null) {
            (encoder).writeIndex(0);
            (encoder).writeNull();
        } else {
            (encoder).writeIndex(1);
            (encoder).writeLong(((Long) testLongUnion0));
        }
    }

    @SuppressWarnings("unchecked")
    private void serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives3(IndexedRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        if (data.get(7) == null) {
            throw new NullPointerException("null value for (non-nullable) double field 'testDouble' of record FastGenericSerializerGeneratorTest_shouldWritePrimitives");
        }
        (encoder).writeDouble(((Double) data.get(7)));
        Double testDoubleUnion0 = ((Double) data.get(8));
        if (testDoubleUnion0 == null) {
            (encoder).writeIndex(0);
            (encoder).writeNull();
        } else {
            (encoder).writeIndex(1);
            (encoder).writeDouble(((Double) testDoubleUnion0));
        }
    }

    @SuppressWarnings("unchecked")
    private void serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives4(IndexedRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        if (data.get(9) == null) {
            throw new NullPointerException("null value for (non-nullable) float field 'testFloat' of record FastGenericSerializerGeneratorTest_shouldWritePrimitives");
        }
        (encoder).writeFloat(((Float) data.get(9)));
        Float testFloatUnion0 = ((Float) data.get(10));
        if (testFloatUnion0 == null) {
            (encoder).writeIndex(0);
            (encoder).writeNull();
        } else {
            (encoder).writeIndex(1);
            (encoder).writeFloat(((Float) testFloatUnion0));
        }
    }

    @SuppressWarnings("unchecked")
    private void serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives5(IndexedRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        if (data.get(11) == null) {
            throw new NullPointerException("null value for (non-nullable) boolean field 'testBoolean' of record FastGenericSerializerGeneratorTest_shouldWritePrimitives");
        }
        (encoder).writeBoolean(((Boolean) data.get(11)));
        Boolean testBooleanUnion0 = ((Boolean) data.get(12));
        if (testBooleanUnion0 == null) {
            (encoder).writeIndex(0);
            (encoder).writeNull();
        } else {
            (encoder).writeIndex(1);
            (encoder).writeBoolean(((Boolean) testBooleanUnion0));
        }
    }

    @SuppressWarnings("unchecked")
    private void serialize_FastGenericSerializerGeneratorTest_shouldWritePrimitives6(IndexedRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        if (data.get(13) == null) {
            throw new NullPointerException("null value for (non-nullable) bytes field 'testBytes' of record FastGenericSerializerGeneratorTest_shouldWritePrimitives");
        }
        (encoder).writeBytes(((ByteBuffer) data.get(13)));
        ByteBuffer testBytesUnion0 = ((ByteBuffer) data.get(14));
        if (testBytesUnion0 == null) {
            (encoder).writeIndex(0);
            (encoder).writeNull();
        } else {
            (encoder).writeIndex(1);
            (encoder).writeBytes(((ByteBuffer) testBytesUnion0));
        }
    }

}
