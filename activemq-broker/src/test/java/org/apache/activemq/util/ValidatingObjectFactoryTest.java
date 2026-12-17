package org.apache.activemq.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.List;

import org.apache.activemq.broker.BrokerService;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class ValidatingObjectFactoryTest {

    private static final String TRANSLATOR_PATH = "META-INF/services/org/apache/activemq/transport/frametranslator/";

    private FactoryFinder.ObjectFactory original;

    @Before
    public void setUp() {
        original = FactoryFinder.getObjectFactory();
    }

    @After
    public void tearDown() {
        FactoryFinder.setObjectFactory(original);
    }

    @Test
    public void testTraversalIsRejected() throws Exception {
        RecordingObjectFactory delegate = new RecordingObjectFactory();
        ValidatingObjectFactory factory = new ValidatingObjectFactory(delegate);
        String[] keys = {"../../broker/xbean", "..", ".", "a/../../b", "..\\..\\broker\\xbean", "a\\b", "/broker", "a//b", ""};
        for (String key : keys) {
            try {
                factory.create(TRANSLATOR_PATH + key);
                fail("Expected InstantiationException for key " + key);
            } catch (InstantiationException expected) {
            }
        }
        assertTrue(delegate.paths.isEmpty());
    }

    @Test
    public void testValidPathIsDelegated() throws Exception {
        RecordingObjectFactory delegate = new RecordingObjectFactory();
        ValidatingObjectFactory factory = new ValidatingObjectFactory(delegate);
        assertSame(delegate, factory.create(TRANSLATOR_PATH + "jms-json"));
        assertEquals(1, delegate.paths.size());
        assertEquals(TRANSLATOR_PATH + "jms-json", delegate.paths.get(0));
    }

    @Test
    public void testInstallWrapsOnce() throws Exception {
        RecordingObjectFactory delegate = new RecordingObjectFactory();
        FactoryFinder.setObjectFactory(delegate);
        ValidatingObjectFactory.install();
        FactoryFinder.ObjectFactory installed = FactoryFinder.getObjectFactory();
        assertTrue(installed instanceof ValidatingObjectFactory);
        ValidatingObjectFactory.install();
        assertSame(installed, FactoryFinder.getObjectFactory());

        assertSame(delegate, new FactoryFinder(TRANSLATOR_PATH).newInstance("jms-json"));
        assertEquals(1, delegate.paths.size());
    }

    @Test
    public void testBrokerStartBlocksFinderTraversal() throws Exception {
        FactoryFinder.setObjectFactory(original);
        BrokerService broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        try {
            broker.start();
            assertTrue(FactoryFinder.getObjectFactory() instanceof ValidatingObjectFactory);
            try {
                new FactoryFinder(TRANSLATOR_PATH).newInstance("../../broker/xbean");
                fail("Expected InstantiationException");
            } catch (InstantiationException expected) {
            }
            try {
                new FactoryFinder("META-INF/services/org/apache/activemq/web/view/").newInstance("..\\..\\broker\\xbean");
                fail("Expected InstantiationException");
            } catch (InstantiationException expected) {
            }
        } finally {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    private static class RecordingObjectFactory implements FactoryFinder.ObjectFactory {

        final List<String> paths = new ArrayList<String>();

        @Override
        public Object create(String path) {
            paths.add(path);
            return this;
        }
    }
}
