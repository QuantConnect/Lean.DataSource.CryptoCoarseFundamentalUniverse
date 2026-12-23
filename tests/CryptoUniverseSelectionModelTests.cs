/*
 * QUANTCONNECT.COM - Democratizing Finance, Empowering Individuals.
 * Lean Algorithmic Trading Engine v2.0. Copyright 2014 QuantConnect Corporation.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
*/

using System;
using System.Collections.Generic;
using System.Linq;
using NUnit.Framework;
using Python.Runtime;
using QuantConnect.Algorithm;
using QuantConnect.Algorithm.Framework.Selection;
using QuantConnect.Data.UniverseSelection;
using QuantConnect.DataSource;
using QuantConnect.Python;

namespace QuantConnect.DataLibrary.Tests
{
    [TestFixture]
    public class CryptoUniverseSelectionModelTests
    {
        private static readonly Symbol _btcusd = Symbol.Create("BTCUSD", SecurityType.Crypto, Market.Coinbase);
        private static readonly Symbol _ethusd = Symbol.Create("ETHUSD", SecurityType.Crypto, Market.Coinbase);

        private QCAlgorithm _algorithm;

        [OneTimeSetUp]
        public void OneTimeSetUp()
        {
            PythonInitializer.Initialize();
        }

        [OneTimeTearDown]
        public void OneTimeTearDown()
        {
            PythonInitializer.Shutdown();
        }

        [SetUp]
        public void SetUp()
        {
            _algorithm = new QCAlgorithm();
        }

        [Test]
        public void SelectsWithTheSelector()
        {
            var model = new CryptoUniverseSelectionModel(Market.Coinbase, SelectBitcoin);

            Assert.AreEqual(new[] { _btcusd }, PerformSelection(model));
        }

        [Test]
        public void SelectsWithTheOverriddenMethod()
        {
            Assert.AreEqual(new[] { _ethusd }, PerformSelection(new EtherUniverseSelectionModel()));
        }

        [Test]
        public void ThrowsWithoutSelectorOrOverriddenMethod()
        {
            var model = new CryptoUniverseSelectionModel(Market.Coinbase);

            Assert.Throws<NotImplementedException>(() => PerformSelection(model));
        }

        [Test]
        public void FallsBackToTheAlgorithmUniverseSettings()
        {
            var model = new CryptoUniverseSelectionModel(Market.Coinbase, SelectBitcoin);

            Assert.AreSame(_algorithm.UniverseSettings, model.CreateUniverses(_algorithm).Single().UniverseSettings);
        }

        [Test]
        public void UsesTheGivenUniverseSettings()
        {
            var universeSettings = new UniverseSettings(_algorithm.UniverseSettings);
            var model = new CryptoUniverseSelectionModel(Market.Coinbase, SelectBitcoin, universeSettings);

            Assert.AreSame(universeSettings, model.CreateUniverses(_algorithm).Single().UniverseSettings);
        }

        [Test]
        public void KeepsTheSameUniverseWhenAnotherModelRefreshes()
        {
            var model = new CompositeUniverseSelectionModel(
                new CryptoUniverseSelectionModel(Market.Coinbase, SelectBitcoin),
                new RefreshingUniverseSelectionModel());

            var universe = model.CreateUniverses(_algorithm).Single();

            Assert.AreSame(universe, model.CreateUniverses(_algorithm).Single());
        }

        [TestCase("CryptoUniverseSelectionModel(Market.COINBASE, select_bitcoin)", "BTCUSD", false)]
        [TestCase("CryptoUniverseSelectionModel(Market.COINBASE, select_bitcoin, universe_settings)", "BTCUSD", true)]
        [TestCase("EtherUniverseSelectionModel(Market.COINBASE)", "ETHUSD", false)]
        [TestCase("EtherUniverseSelectionModel(Market.COINBASE, universe_settings)", "ETHUSD", true)]
        public void SelectsFromPython(string constructor, string expectedTicker, bool usesGivenSettings)
        {
            var universeSettings = new UniverseSettings(_algorithm.UniverseSettings);
            using (Py.GIL())
            {
                dynamic module = PyModule.FromString("CryptoUniverseSelectionModelTests", $@"
from clr import AddReference
AddReference('QuantConnect.Common')
AddReference('QuantConnect.DataSource.CryptoCoarseFundamental')
from QuantConnect import Market
from QuantConnect.Data.UniverseSelection import CryptoUniverseSelectionModel

def select_bitcoin(data):
    return [x.symbol for x in data if x.symbol.value == 'BTCUSD']

class EtherUniverseSelectionModel(CryptoUniverseSelectionModel):
    def select(self, algorithm, data):
        return [x.symbol for x in data if x.symbol.value == 'ETHUSD']

def create_model(universe_settings):
    return {constructor}");
                _algorithm.SetUniverseSelection((PyObject)module.create_model(universeSettings));
            }

            var universe = _algorithm.UniverseSelection.CreateUniverses(_algorithm).Single();

            Assert.AreSame(usesGivenSettings ? universeSettings : _algorithm.UniverseSettings, universe.UniverseSettings);
            Assert.AreEqual(new[] { expectedTicker }, PerformSelection(_algorithm.UniverseSelection).Select(x => x.Value));
        }

        private static IEnumerable<Symbol> SelectBitcoin(IEnumerable<CryptoUniverse> data)
        {
            return data.Select(x => x.Symbol).Where(x => x == _btcusd);
        }

        private List<Symbol> PerformSelection(IUniverseSelectionModel model)
        {
            var data = new BaseDataCollection(DateTime.UtcNow, _btcusd, new[] { _btcusd, _ethusd }.Select(x => new CryptoUniverse { Symbol = x }));
            return model.CreateUniverses(_algorithm).Single().SelectSymbols(DateTime.UtcNow, data).ToList();
        }

        private class EtherUniverseSelectionModel : CryptoUniverseSelectionModel
        {
            public EtherUniverseSelectionModel()
                : base(Market.Coinbase)
            {
            }

            public override IEnumerable<Symbol> Select(QCAlgorithm algorithm, IEnumerable<CryptoUniverse> data)
            {
                return data.Select(x => x.Symbol).Where(x => x == _ethusd);
            }
        }

        private class RefreshingUniverseSelectionModel : UniverseSelectionModel
        {
            public override DateTime GetNextRefreshTimeUtc() => DateTime.MinValue;

            public override IEnumerable<Universe> CreateUniverses(QCAlgorithm algorithm) => Enumerable.Empty<Universe>();
        }
    }
}
