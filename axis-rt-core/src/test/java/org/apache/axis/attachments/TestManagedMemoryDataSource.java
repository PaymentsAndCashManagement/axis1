/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.axis.attachments;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.util.Arrays;

import javax.activation.DataHandler;
import javax.xml.transform.Source;
import javax.xml.transform.stream.StreamSource;

import junit.framework.TestCase;
import org.apache.axis.utils.JavaUtils;

public class TestManagedMemoryDataSource extends TestCase {
    public void testSpillToDiskWithShortReads() throws Exception {
        int[] sizes = {0, 16384, 16385, 20122, 65543};
        int[] chunks = {1024, 4096, 32768};
        for (int i = 0; i < sizes.length; i++) {
            for (int j = 0; j < chunks.length; j++) {
                assertCachedContents(sizes[i], chunks[j], 16384);
            }
        }
    }

    public void testFlushClosedMemoryCacheToDisk() throws Exception {
        int[] sizes = {0, 1, 32768, 32769, 65543};
        for (int i = 0; i < sizes.length; i++) {
            assertCachedContents(sizes[i], 4096, 100000);
        }
    }

    public void testDetachedHandlerSurvivesAttachmentDisposal() throws Exception {
        assertDetachedHandlerSurvivesAttachmentDisposal(false);
        assertDetachedHandlerSurvivesAttachmentDisposal(true);
    }

    public void testConvertedSourceSurvivesAttachmentDisposal() throws Exception {
        byte[] expected = new byte[20122];
        Arrays.fill(expected, (byte) 42);
        ManagedMemoryDataSource source = new ManagedMemoryDataSource(
                new ByteArrayInputStream(expected), 16384, "application/octet-stream", true);
        try {
            AttachmentPart part = new AttachmentPart(new DataHandler(source));
            StreamSource converted = (StreamSource) JavaUtils.convert(part, Source.class);
            part.dispose();
            InputStream input = converted.getInputStream();
            try {
                ByteArrayOutputStream output = new ByteArrayOutputStream();
                byte[] buffer = new byte[4096];
                int count;
                while ((count = input.read(buffer)) != -1) {
                    output.write(buffer, 0, count);
                }
                assertTrue(Arrays.equals(expected, output.toByteArray()));
            } finally {
                input.close();
            }
        } finally {
            source.delete();
        }
    }

    public void testFinalizationDeletesCacheFile() throws Throwable {
        ManagedMemoryDataSource source = new ManagedMemoryDataSource(
                new ByteArrayInputStream(new byte[20122]), 16384,
                "application/octet-stream", true);
        File file = new File(source.getName());
        try {
            assertTrue(file.exists());
            source.finalize();
            assertFalse(file.exists());
        } finally {
            source.delete();
        }
    }

    private void assertDetachedHandlerSurvivesAttachmentDisposal(boolean convert)
            throws Exception {
        byte[] expected = new byte[20122];
        for (int i = 0; i < expected.length; i++) {
            expected[i] = (byte) (i * 31);
        }
        ManagedMemoryDataSource source = new ManagedMemoryDataSource(
                new ByteArrayInputStream(expected), 16384, "application/octet-stream", true);
        try {
            AttachmentPart part = new AttachmentPart(new DataHandler(source));
            assertNotNull(part.getAttachmentFile());
            DataHandler handler = convert
                    ? (DataHandler) JavaUtils.convert(part, DataHandler.class)
                    : AttachmentUtils.getDetachedActivationDataHandler(part);
            part.dispose();
            InputStream input = handler.getInputStream();
            try {
                ByteArrayOutputStream output = new ByteArrayOutputStream();
                byte[] buffer = new byte[4096];
                int count;
                while ((count = input.read(buffer)) != -1) {
                    output.write(buffer, 0, count);
                }
                assertTrue(Arrays.equals(expected, output.toByteArray()));
            } finally {
                input.close();
            }
        } finally {
            source.delete();
        }
    }

    private void assertCachedContents(int size, final int chunkSize, int maxCached)
            throws Exception {
        byte[] expected = new byte[size];
        for (int i = 0; i < size; i++) {
            expected[i] = (byte) (i * 31);
        }
        InputStream input = new ByteArrayInputStream(expected) {
            public synchronized int read(byte[] b, int off, int len) {
                return super.read(b, off, Math.min(len, chunkSize));
            }
        };
        ManagedMemoryDataSource source =
                new ManagedMemoryDataSource(input, maxCached, "application/octet-stream", true);
        try {
            String filename = source.getName();
            assertNotNull(filename);
            InputStream cached = new FileInputStream(filename);
            try {
                ByteArrayOutputStream output = new ByteArrayOutputStream();
                byte[] buffer = new byte[4096];
                int count;
                while ((count = cached.read(buffer)) != -1) {
                    output.write(buffer, 0, count);
                }
                assertTrue("Unexpected cached contents for size " + size
                        + ", chunk size " + chunkSize + ", cache limit " + maxCached,
                        Arrays.equals(expected, output.toByteArray()));
            } finally {
                cached.close();
            }
        } finally {
            source.delete();
        }
    }
}
