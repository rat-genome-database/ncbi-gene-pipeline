package edu.mcw.rgd.pipelines;

import edu.mcw.rgd.datamodel.SpeciesType;
import edu.mcw.rgd.process.Utils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.xml.XmlBeanDefinitionReader;
import org.springframework.core.io.FileSystemResource;

import java.util.*;

/**
 * @author mtutaj
 * @since Aug 2, 2018
 */
public class Manager {

    Dao dao = new Dao();
    private String version;

    Logger logStatus = LogManager.getLogger("status");

    public static void main(String[] args) throws Exception {

        Logger log = LogManager.getLogger("status");
        long time0 = System.currentTimeMillis();

        try {
            DefaultListableBeanFactory bf = new DefaultListableBeanFactory();
            new XmlBeanDefinitionReader(bf).loadBeanDefinitions(new FileSystemResource("properties/AppConfigure.xml"));
            Manager manager = (Manager) (bf.getBean("manager"));

            for( String arg: args ) {
                switch (arg) {
                    case "--load_rna_seqs" -> {
                        SeqLoader seqLoader = (SeqLoader) (bf.getBean("rnaSeqLoader"));
                        manager.run(seqLoader);
                    }
                    case "--load_protein_seqs" -> {
                        SeqLoader seqLoader = (SeqLoader) (bf.getBean("proteinSeqLoader"));
                        manager.run(seqLoader);
                    }
                    case "--ncbi_gene_history" -> {
                        NcbiGeneHistoryLoader loader = (NcbiGeneHistoryLoader) (bf.getBean("ncbiGeneHistoryLoader"));
                        loader.run();
                    }
                    case "--reactivate_genes" -> {
                        // this module is dangerous and it should be run manually
                        GeneReactivator reactivator = (GeneReactivator) (bf.getBean("geneReactivator"));
                        reactivator.run();
                    }
                    case "--load_human_genes" -> {
                        NcbiHumanGeneLoader loader = (NcbiHumanGeneLoader) (bf.getBean("ncbiHumanGeneLoader"));
                        loader.run();
                    }
                    case "--qc_transcripts" -> {
                        TranscriptQC transcriptQC = (TranscriptQC) (bf.getBean("transcriptQC"));
                        transcriptQC.run();
                    }
                    default -> System.out.println("WARN: unknown cmdline parameter");
                }
            }

            log.info("=== OK === elapsed time: "+Utils.formatElapsedTime(time0, System.currentTimeMillis()));
        } catch(Exception e) {
            Utils.printStackTrace(e, log);
            log.error("=== FAILED === elapsed time: "+Utils.formatElapsedTime(time0, System.currentTimeMillis()));
            System.exit(1);
        }
    }

    void run(SeqLoader seqLoader) throws Exception {

        logStatus.info("");
        logStatus.info("======");
        logStatus.info(this.getVersion());
        logStatus.info(dao.getConnectionInfo());

        List<Integer> speciesTypeKeys = new ArrayList(SpeciesType.getSpeciesTypeKeys());
        Collections.shuffle(speciesTypeKeys);
        for( int speciesTypeKey: speciesTypeKeys ) {
            logStatus.info("");

            if( speciesTypeKey>0 ) {
                seqLoader.run(speciesTypeKey);
            }
        }
    }

    public void setVersion(String version) {
        this.version = version;
    }

    public String getVersion() {
        return version;
    }
}
