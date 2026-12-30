/*
 * The MIT License (MIT)
 *
 * Copyright (c) 2020-2030 The XdagJ Developers
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

package io.xdag.xrc;

import io.xdag.Kernel;
import io.xdag.Wallet;
import io.xdag.cli.XdagCli;
import io.xdag.config.DevnetConfig;
import io.xdag.core.Address;
import io.xdag.core.Block;
import io.xdag.core.BlockInfo;
import io.xdag.core.BlockchainImpl;
import io.xdag.core.ImportResult;
import io.xdag.core.XAmount;
import io.xdag.core.XUnit;
import io.xdag.core.XdagBlock;
import io.xdag.core.XdagField;
import io.xdag.crypto.SampleKeys;
import io.xdag.crypto.keys.AddressUtils;
import io.xdag.crypto.keys.ECKeyPair;
import io.xdag.db.AddressStore;
import io.xdag.db.SnapshotManifest;
import io.xdag.db.rocksdb.AddressStoreImpl;
import io.xdag.db.rocksdb.BlockStoreImpl;
import io.xdag.db.rocksdb.DatabaseFactory;
import io.xdag.db.rocksdb.DatabaseName;
import io.xdag.db.rocksdb.OrphanBlockStoreImpl;
import io.xdag.db.rocksdb.RocksdbFactory;
import io.xdag.db.rocksdb.RocksdbKVSource;
import io.xdag.utils.XdagTime;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.MutableBytes32;
import org.apache.tuweni.units.bigints.UInt64;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Snapshot guard tests: a node must install the CONTRACT database of a matching snapshot and must
 * refuse a snapshot whose contract state is stale or missing.
 */
public class XrcSnapshotGuardTest {

    private static final long SNAPSHOT_HEIGHT = 5;

    @Rule
    public TemporaryFolder root = new TemporaryFolder();

    private final ECKeyPair key = ECKeyPair.fromPrivateKey(SampleKeys.SRIVATE_KEY);

    private DevnetConfig config;
    private Path dir;
    private final List<DatabaseFactory> databases = new ArrayList<>();

    private void prepareConfig(boolean snapshotEnabled, long snapshotHeight) {
        config = new DevnetConfig();
        dir = root.getRoot().toPath();
        config.getNodeSpec().setStoreDir(dir.toString());
        config.getNodeSpec().setStoreBackupDir(dir.toString());
        config.setWalletFilePath(dir.resolve("wallet.dat").toString());
        config.setXrcEnabled(true);
        config.setXrcActivationHeight(0);
        config.setXrcChainId(0x5846);
        if (snapshotEnabled) {
            config.getSnapshotSpec().snapshotEnable();
            config.getSnapshotSpec().setSnapshotJ(true);
            config.getSnapshotSpec().setSnapshotHeight(snapshotHeight);
            config.getSnapshotSpec().setSnapshotTime(1234567L);
        }
    }

    private Kernel kernelWithStores() {
        Wallet wallet = new Wallet(config);
        wallet.unlock("password");
        wallet.setAccounts(List.of(key));
        wallet.flush();

        Kernel kernel = new Kernel(config, key);
        kernel.setWallet(wallet);
        DatabaseFactory dbFactory = new RocksdbFactory(config);
        databases.add(dbFactory);
        kernel.setDbFactory(dbFactory);

        BlockStoreImpl blockStore = new BlockStoreImpl(
                dbFactory.getDB(DatabaseName.INDEX),
                dbFactory.getDB(DatabaseName.BLOCK),
                dbFactory.getDB(DatabaseName.TIME),
                dbFactory.getDB(DatabaseName.TXHISTORY));
        blockStore.start();
        kernel.setBlockStore(blockStore);

        OrphanBlockStoreImpl orphan = new OrphanBlockStoreImpl(dbFactory.getDB(DatabaseName.ORPHANIND), kernel);
        orphan.start();
        kernel.setOrphanBlockStore(orphan);

        AddressStoreImpl addressStore = new AddressStoreImpl(dbFactory.getDB(DatabaseName.ADDRESS));
        addressStore.start();
        kernel.setAddressStore(addressStore);
        kernel.setTxHistoryStore(Mockito.mock(io.xdag.db.TransactionHistoryStore.class));
        return kernel;
    }

    private void closeStores() {
        databases.forEach(DatabaseFactory::close);
        databases.clear();
    }

    @After
    public void tearDown() {
        closeStores();
    }

    private void writeSnapshotContract(long lastAppliedHeight) throws Exception {
        writeSnapshotContract(lastAppliedHeight, null, null, null, 0);
    }

    private void writeSnapshotContract(long lastAppliedHeight, String dbDigest,
                                       String manifestDigest, String network, int chainId)
            throws Exception {
        Path snapshotDir = SnapshotManifest.directory(dir.toString());
        Files.createDirectories(snapshotDir);
        Path contractDir = snapshotDir.resolve("CONTRACT");
        Files.createDirectories(contractDir);

        RocksdbKVSource source = new RocksdbKVSource("SNAPSHOT/CONTRACT");
        source.setConfig(config);
        source.init();
        try {
            XrcContractStore store = new XrcContractStore(source);
            store.putMeta(XrcContractStore.META_LAST_HEIGHT,
                    XrcGasMarket.longToBytes(lastAppliedHeight));
            if (dbDigest != null) {
                store.putMeta(XrcContractStore.META_STATE_DIGEST,
                        org.bouncycastle.util.encoders.Hex.decode(dbDigest));
            }
            XrcGasMarket market = new XrcGasMarket(store, 0);
            for (long height = 1; height <= lastAppliedHeight; height++) {
                market.beginBlock(height);
                market.commitBlock(new XrcBlockContext(height, market.baseFeeAt(height),
                        XrcConstants.BLOCK_GAS_LIMIT, null));
                store.put(XrcContractStore.metaKey(
                                ("gasDigest/" + height).getBytes(StandardCharsets.UTF_8)),
                        new byte[32]);
            }
        } finally {
            source.close();
        }
        new SnapshotManifest(SNAPSHOT_HEIGHT, 1234567L, true, lastAppliedHeight,
                network, chainId, manifestDigest).write(snapshotDir);
    }

    @Test
    public void testMatchingSnapshotIsInstalledBeforeTheEngineStarts() throws Exception {
        prepareConfig(true, SNAPSHOT_HEIGHT);
        writeSnapshotContract(SNAPSHOT_HEIGHT);
        Kernel kernel = kernelWithStores();

        XrcEngine engine = XrcEngine.create(kernel);
        assertEquals(SNAPSHOT_HEIGHT, engine.getLastAppliedHeight());
        assertTrue("the snapshot CONTRACT database must be copied into the live database",
                Files.isDirectory(dir.resolve("CONTRACT")));
    }

    @Test
    public void testSnapshotContractDigestMismatchIsRefused() throws Exception {
        prepareConfig(true, SNAPSHOT_HEIGHT);
        writeSnapshotContract(SNAPSHOT_HEIGHT, "11".repeat(32), "22".repeat(32), "devnet",
                0x5846);
        Kernel kernel = kernelWithStores();

        try {
            XrcEngine.create(kernel);
            fail("a snapshot whose CONTRACT digest does not match its manifest must be refused");
        } catch (IllegalStateException expected) {
            Throwable cause = expected.getCause() == null ? expected : expected.getCause();
            assertTrue(cause.getMessage(), cause.getMessage().contains("digest mismatch"));
        }
    }

    @Test
    public void testSnapshotNetworkMismatchIsRefused() throws Exception {
        prepareConfig(true, SNAPSHOT_HEIGHT);
        writeSnapshotContract(SNAPSHOT_HEIGHT, null, null, "testnet", 0x5846);
        Kernel kernel = kernelWithStores();

        try {
            XrcEngine.create(kernel);
            fail("a snapshot from another network must be refused");
        } catch (IllegalStateException expected) {
            Throwable cause = expected.getCause() == null ? expected : expected.getCause();
            assertTrue(cause.getMessage(), cause.getMessage().contains("network mismatch"));
        }
    }

    @Test
    public void testSnapshotChainIdMismatchIsRefused() throws Exception {
        prepareConfig(true, SNAPSHOT_HEIGHT);
        writeSnapshotContract(SNAPSHOT_HEIGHT, null, null, "devnet", 22596);
        Kernel kernel = kernelWithStores();

        try {
            XrcEngine.create(kernel);
            fail("a snapshot from another chain id must be refused");
        } catch (IllegalStateException expected) {
            Throwable cause = expected.getCause() == null ? expected : expected.getCause();
            assertTrue(cause.getMessage(), cause.getMessage().contains("chain id mismatch"));
        }
    }

    @Test
    public void testStaleSnapshotContractStateIsRefused() throws Exception {
        prepareConfig(true, SNAPSHOT_HEIGHT);
        writeSnapshotContract(SNAPSHOT_HEIGHT - 1);
        Kernel kernel = kernelWithStores();

        try {
            XrcEngine.create(kernel);
            fail("a snapshot whose CONTRACT state is behind the snapshot height must be refused");
        } catch (IllegalStateException expected) {
            Throwable cause = expected.getCause() == null ? expected : expected.getCause();
            assertTrue(cause.getMessage(), cause.getMessage().contains("stale or partial"));
        }
    }

    @Test
    public void testSnapshotWithoutContractDatabaseIsRefused() throws Exception {
        prepareConfig(true, SNAPSHOT_HEIGHT);
        Path snapshotDir = SnapshotManifest.directory(dir.toString());
        Files.createDirectories(snapshotDir);
        new SnapshotManifest(SNAPSHOT_HEIGHT, 1234567L, true, SNAPSHOT_HEIGHT).write(snapshotDir);
        Kernel kernel = kernelWithStores();

        try {
            XrcEngine.create(kernel);
            fail("a snapshot without the CONTRACT database must be refused");
        } catch (IllegalStateException expected) {
            Throwable cause = expected.getCause() == null ? expected : expected.getCause();
            assertTrue(cause.getMessage(), cause.getMessage().contains("CONTRACT"));
        }
    }

    @Test
    public void testSnapshotNodeRestartsWithLiveStateAfterAdvancingOneBlock() throws Exception {
        prepareConfig(true, SNAPSHOT_HEIGHT);
        String digest = "33".repeat(32);
        writeSnapshotContract(SNAPSHOT_HEIGHT, digest, digest, "devnet", 0x5846);

        Kernel kernel = kernelWithStores();
        XrcEngine engine = XrcEngine.create(kernel);
        assertEquals(SNAPSHOT_HEIGHT, engine.getLastAppliedHeight());
        kernel.getBlockStore().setSnapshotBoot();

        BlockInfo info = new BlockInfo();
        info.setHeight(SNAPSHOT_HEIGHT + 1);
        Block mainBlock = Mockito.mock(Block.class);
        Mockito.when(mainBlock.getInfo()).thenReturn(info);
        XrcBlockContext context = engine.beginBlock(mainBlock);
        engine.finishBlock(context);
        Bytes32 advancedDigest = engine.getStateDigest();
        assertNotEquals("an empty block must advance the gas digest",
                Bytes32.wrap(new byte[32]), advancedDigest);
        assertEquals(SNAPSHOT_HEIGHT + 1, engine.getLastAppliedHeight());

        closeStores();

        Kernel reopened = kernelWithStores();
        XrcEngine restarted = XrcEngine.create(reopened);
        assertEquals("the advanced live state must survive a restart",
                SNAPSHOT_HEIGHT + 1, restarted.getLastAppliedHeight());
        assertEquals(advancedDigest, restarted.getStateDigest());
    }

    @Test
    public void snapshotMatchesContinuousChainThroughRestartAndReorg() throws Exception {
        Path sourceDir = root.newFolder().toPath();
        Path restoredDir = root.newFolder().toPath();
        Kernel continuous = openNode(root.newFolder().toPath(), false);
        Kernel source = openNode(sourceDir, false);
        Bytes sender = AddressUtils.toBytesAddress(key.getPublicKey());
        Bytes miner = Bytes.fromHexString("55".repeat(20));
        for (Kernel node : List.of(continuous, source)) {
            node.getAddressStore().setBalanceRaw(sender.toArray(), UInt64.valueOf(1000L << 32));
            node.getAddressStore().updateAllBalance(XAmount.of(1000, XUnit.XDAG));
            // One native unit is invisible in the nine-decimal RPC representation.
            node.getAddressStore().setBalanceRaw(miner.toArray(), UInt64.ONE);
        }
        XrcService service = new XrcService(continuous);
        byte[] counter = Bytes.fromHexString("600a600c600039600a6000f360005460010160005500").toArray();
        XrcService.Submission deploy = service.deploy(key, UInt64.ONE, 1_000_000,
                continuous.getXrcEngine().getBaseFee(), 0, counter);
        Block first = mainBlock(null, deploy, miner);
        apply(continuous, first, deploy);
        apply(source, first, deploy);
        assertSameState(continuous, source, deploy, sender, miner);
        source.getDbFactory().close();

        XdagCli cli = new XdagCli();
        cli.setConfig(source.getConfig());
        cli.makeSnapshot(false);
        SnapshotManifest.copyRecursively(sourceDir.resolve("SNAPSHOT"), restoredDir.resolve("SNAPSHOT"));
        Kernel restored = openNode(restoredDir, true);
        assertSameState(continuous, restored, deploy, sender, miner);
        UInt64 senderBefore = restored.getAddressStore().getBalanceRaw(sender.toArray());

        XrcService.Submission call = service.call(key, UInt64.valueOf(2), deploy.getContractAddress(),
                new byte[0], 300_000, 300L, 0);
        Block second = mainBlock(first, call, miner);
        apply(continuous, second, call);
        Block fork = apply(restored, second, call);
        assertSameState(continuous, restored, call, sender, miner);

        // Undo down to the snapshot boundary, then replay the same call from the block store.
        BlockchainImpl chain = (BlockchainImpl) restored.getBlockchain();
        chain.rollTx(fork);
        chain.unSetMain(fork);
        assertNull(restored.getXrcEngine().getReceipt(call.getTransactionBlock().getHashLow()));
        assertEquals(restored.resolveSnapshot().getStateDigest(),
                restored.getXrcEngine().getStateDigest().toUnprefixedHexString());
        assertEquals(senderBefore, restored.getAddressStore().getBalanceRaw(sender.toArray()));
        assertEquals(UInt64.ONE, restored.getAddressStore().getBalanceRaw(miner.toArray()));
        chain.setMain(fork);
        assertSameState(continuous, restored, call, sender, miner);
        restored.getDbFactory().close();

        Kernel restarted = openNode(restoredDir, false);
        assertSameState(continuous, restarted, call, sender, miner);
        XrcService.Submission next = service.call(key, UInt64.valueOf(3), deploy.getContractAddress(),
                new byte[0], 300_000, 300L, 0);
        Block third = mainBlock(second, next, miner);
        apply(continuous, third, next);
        apply(restarted, third, next);
        assertSameState(continuous, restarted, next, sender, miner);
        assertEquals(2, restarted.getXrcEngine().getStorage(deploy.getContractAddress(), Bytes32.ZERO).intValue());
    }

    private Kernel openNode(Path store, boolean restore) {
        prepareConfig(false, 0);
        config.setStoreDir(store.toString());
        config.setStoreBackupDir(store.toString());
        config.setWalletFilePath(store.resolve("wallet.dat").toString());
        if (restore) {
            SnapshotManifest manifest = SnapshotManifest.load(store.toString());
            config.snapshotEnable();
            config.setSnapshotJ(true);
            config.setSnapshotHeight(manifest.getHeight());
            config.setSnapshotTime(XdagTime.getEndOfEpoch(manifest.getTime()) + 1);
        }
        Kernel node = kernelWithStores();
        node.setXrcEngine(XrcEngine.create(node));
        BlockchainImpl chain = new BlockchainImpl(node);
        node.setBlockchain(chain);
        chain.stopCheckMain();
        chain.getXdagTopStatus().setTopDiff(BigInteger.valueOf(Long.MAX_VALUE));
        if (restore) {
            node.getBlockStore().saveSnapshotBoot(node.resolveSnapshot());
        }
        return node;
    }

    private Block mainBlock(Block parent, XrcService.Submission submission, Bytes miner) {
        Block tx = submission.getTransactionBlock();
        List<Address> refs = new ArrayList<>();
        long time = tx.getTimestamp() + 1;
        if (parent != null) {
            refs.add(new Address(parent.getHashLow(), XdagField.FieldType.XDAG_FIELD_OUT, false));
            time = Math.max(time, parent.getTimestamp() + 1);
        }
        refs.add(new Address(tx.getHashLow(), XdagField.FieldType.XDAG_FIELD_OUT, false));
        MutableBytes32 coinbase = MutableBytes32.create();
        coinbase.set(8, miner);
        refs.add(new Address(coinbase, XdagField.FieldType.XDAG_FIELD_COINBASE, XAmount.ZERO, true));
        Block main = new Block(config, XdagTime.isEndOfEpoch(time) ? time + 1 : time, refs, true);
        main.signOut(key);
        return main;
    }

    private Block apply(Kernel node, Block main, XrcService.Submission submission) {
        BlockchainImpl chain = (BlockchainImpl) node.getBlockchain();
        for (Block payload : submission.getPayloadBlocks().reversed()) {
            ImportResult result = chain.tryToConnect(new Block(new XdagBlock(payload.getXdagBlock().getData().toArray())));
            assertNotEquals(result.getErrorInfo(), ImportResult.INVALID_BLOCK, result);
        }
        Block tx = new Block(new XdagBlock(submission.getTransactionBlock().getXdagBlock().getData().toArray()));
        assertEquals(ImportResult.IMPORTED_NOT_BEST, chain.tryToConnect(tx));
        Block local = new Block(new XdagBlock(main.getXdagBlock().getData().toArray()));
        assertEquals(ImportResult.IMPORTED_NOT_BEST, chain.tryToConnect(local));
        chain.setMain(local);
        node.getBlockStore().saveXdagStatus(chain.getXdagStats());
        assertTrue(node.getXrcEngine().getReceipt(tx.getHashLow()).isSuccess());
        return local;
    }

    private void assertSameState(Kernel expected, Kernel actual, XrcService.Submission submission,
                                 Bytes sender, Bytes miner) {
        XrcEngine a = expected.getXrcEngine();
        XrcEngine b = actual.getXrcEngine();
        long height = a.getLastAppliedHeight();
        assertFalse(b.isStateCorrupted());
        assertEquals(height, b.getLastAppliedHeight());
        assertEquals(expected.getBlockchain().getBlockByHeight(height).getHash(),
                actual.getBlockchain().getBlockByHeight(height).getHash());
        Bytes32 hash = submission.getTransactionBlock().getHashLow();
        assertArrayEquals(a.getReceipt(hash).serialize(), b.getReceipt(hash).serialize());
        assertEquals(a.getBaseFee(), b.getBaseFee());
        assertEquals(a.getBurnedSupplyNative(), b.getBurnedSupplyNative());
        assertEquals("digest at height " + height, a.getStateDigest(), b.getStateDigest());
        assertEquals(expected.getAddressStore().getAddressSize(), actual.getAddressStore().getAddressSize());
        assertEquals(expected.getAddressStore().getAllBalance(), actual.getAddressStore().getAllBalance());
        assertEquals(expected.getAddressStore().getAmountSumRaw(), actual.getAddressStore().getAmountSumRaw());
        for (Bytes address : List.of(sender, miner)) {
            assertEquals(expected.getAddressStore().getExecutedNonceNum(address.toArray()),
                    actual.getAddressStore().getExecutedNonceNum(address.toArray()));
            assertEquals(expected.getAddressStore().getBalanceRaw(address.toArray()),
                    actual.getAddressStore().getBalanceRaw(address.toArray()));
        }
    }

    @Test
    public void normalRestartUsesIndexedManifestWithoutTheOriginalPackage() throws Exception {
        prepareConfig(true, SNAPSHOT_HEIGHT);
        String digest = "33".repeat(32);
        writeSnapshotContract(SNAPSHOT_HEIGHT, digest, digest, "devnet", 0x5846);
        Kernel kernel = kernelWithStores();
        XrcEngine engine = XrcEngine.create(kernel);
        kernel.getBlockStore().saveSnapshotBoot(kernel.resolveSnapshot());
        BlockInfo info = new BlockInfo();
        info.setHeight(SNAPSHOT_HEIGHT + 1);
        Block main = Mockito.mock(Block.class);
        Mockito.when(main.getInfo()).thenReturn(info);
        engine.finishBlock(engine.beginBlock(main));
        Bytes32 advanced = engine.getStateDigest();
        closeStores();
        SnapshotManifest.deleteRecursively(SnapshotManifest.directory(dir.toString()));

        prepareConfig(false, 0);
        Kernel reopened = kernelWithStores();
        XrcEngine restarted = XrcEngine.create(reopened);
        assertTrue(config.isSnapshotEnabled());
        assertTrue(config.isSnapshotJ());
        assertEquals(SNAPSHOT_HEIGHT, config.getSnapshotHeight());
        assertEquals(XdagTime.getEndOfEpoch(1234567L) + 1, config.getSnapshotTime());
        assertEquals(advanced, restarted.getStateDigest());
        assertEquals(SNAPSHOT_HEIGHT + 1, restarted.getLastAppliedHeight());
    }

    @Test
    public void restartRefusesConflictingBootParametersAndNetwork() {
        prepareConfig(false, 0);
        Kernel kernel = kernelWithStores();
        kernel.getBlockStore().saveSnapshotBoot(new SnapshotManifest(SNAPSHOT_HEIGHT, 1234567L,
                true, SNAPSHOT_HEIGHT, "devnet", 0x5846, null));
        closeStores();

        prepareConfig(true, SNAPSHOT_HEIGHT + 1);
        Kernel reopened = kernelWithStores();
        assertTrue(assertThrows(IllegalStateException.class, reopened::resolveSnapshot)
                .getMessage().contains("height mismatch"));
        config.setSnapshotHeight(SNAPSHOT_HEIGHT);
        config.setSnapshotTime(42);
        assertTrue(assertThrows(IllegalStateException.class, reopened::resolveSnapshot)
                .getMessage().contains("time mismatch"));
        closeStores();

        prepareConfig(false, 0);
        config.setXrcEnabled(false);
        config.setXrcChainId(22596);
        Kernel wrongChain = kernelWithStores();
        assertTrue(assertThrows(IllegalStateException.class, () -> new BlockchainImpl(wrongChain))
                .getMessage().contains("chain id mismatch"));
    }

    @Test
    public void preActivationSnapshotCanCrossActivationAndRestart() throws Exception {
        prepareConfig(true, SNAPSHOT_HEIGHT);
        config.setXrcActivationHeight(SNAPSHOT_HEIGHT + 1);
        Path snapshot = SnapshotManifest.directory(dir.toString());
        RocksdbKVSource empty = new RocksdbKVSource("SNAPSHOT/CONTRACT");
        empty.setConfig(config);
        empty.init();
        empty.close();
        new SnapshotManifest(SNAPSHOT_HEIGHT, 1234567L, true, -1, "devnet", 0x5846,
                "00".repeat(32)).write(snapshot);
        Kernel kernel = kernelWithStores();
        XrcEngine engine = XrcEngine.create(kernel);
        assertEquals(-1, engine.getLastAppliedHeight());
        assertEquals(Bytes32.ZERO, engine.getStateDigest());
        kernel.getBlockStore().saveSnapshotBoot(kernel.resolveSnapshot());
        BlockInfo info = new BlockInfo();
        info.setHeight(SNAPSHOT_HEIGHT + 1);
        Block main = Mockito.mock(Block.class);
        Mockito.when(main.getInfo()).thenReturn(info);
        engine.finishBlock(engine.beginBlock(main));
        Bytes32 advanced = engine.getStateDigest();
        assertNotEquals(Bytes32.ZERO, advanced);
        closeStores();

        prepareConfig(false, 0);
        config.setXrcActivationHeight(SNAPSHOT_HEIGHT + 1);
        XrcEngine restarted = XrcEngine.create(kernelWithStores());
        assertEquals(advanced, restarted.getStateDigest());
        restarted.unwindBlock(main);
        assertEquals(-1, restarted.getLastAppliedHeight());
        assertEquals(Bytes32.ZERO, restarted.getStateDigest());
        restarted.finishBlock(restarted.beginBlock(main));
        assertEquals(advanced, restarted.getStateDigest());
    }

    @Test
    public void testAdvancedLiveStateIsCheckedAgainstItsLiveCheckpoint() throws Exception {
        prepareConfig(true, SNAPSHOT_HEIGHT);
        String digest = "33".repeat(32);
        writeSnapshotContract(SNAPSHOT_HEIGHT, digest, digest, "devnet", 0x5846);

        Kernel kernel = kernelWithStores();
        XrcEngine engine = XrcEngine.create(kernel);
        kernel.getBlockStore().setSnapshotBoot();
        kernel.getBlockStore().saveSnapshotHeight(SNAPSHOT_HEIGHT);
        BlockInfo info = new BlockInfo();
        info.setHeight(SNAPSHOT_HEIGHT + 1);
        Block mainBlock = Mockito.mock(Block.class);
        Mockito.when(mainBlock.getInfo()).thenReturn(info);
        engine.finishBlock(engine.beginBlock(mainBlock));
        closeStores();

        RocksdbKVSource live = new RocksdbKVSource("CONTRACT");
        live.setConfig(config);
        live.init();
        try {
            new XrcContractStore(live).putMeta(XrcContractStore.META_STATE_DIGEST,
                    org.bouncycastle.util.encoders.Hex.decode("44".repeat(32)));
        } finally {
            live.close();
        }

        // The previous release only persisted a marker and height. A normal restart must
        // still check the advanced live checkpoint against the original manifest.
        prepareConfig(false, 0);
        Kernel reopened = kernelWithStores();
        try {
            XrcEngine.create(reopened);
            fail("a live state that does not match its checkpoint must be refused");
        } catch (IllegalStateException expected) {
            Throwable cause = expected.getCause() == null ? expected : expected.getCause();
            assertTrue(cause.getMessage(), cause.getMessage().contains("live CONTRACT state digest mismatch"));
        }
    }

    @Test
    public void testNetworkMismatchIsRefusedBeforeImportWhenXrcIsDisabled() throws Exception {
        prepareConfig(true, SNAPSHOT_HEIGHT);
        config.setXrcEnabled(false);
        writeSnapshotContract(SNAPSHOT_HEIGHT, null, null, "testnet", 0x5846);
        Kernel kernel = kernelWithStores();
        AddressStore addressStore = Mockito.mock(AddressStore.class);
        kernel.setAddressStore(addressStore);

        try {
            new BlockchainImpl(kernel);
            fail("a snapshot from another network must be refused even when XRC is disabled");
        } catch (IllegalStateException expected) {
            Throwable cause = expected.getCause() == null ? expected : expected.getCause();
            assertTrue(cause.getMessage(), cause.getMessage().contains("network mismatch"));
        }
        Mockito.verifyNoInteractions(addressStore);
    }
}
