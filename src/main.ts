import { Context, Etl, Iri, Source, Destination, environments, fromXlsx, loadRdf, toTriplyDb, when } from '@triplyetl/etl/generic'
import { addIri, custom, iri, iris, lowercase, pairs, split, str, triple } from '@triplyetl/etl/ratt'
import { bibo, dct, a } from '@triplyetl/etl/vocab'
import { validate } from '@triplyetl/etl/shacl'

// import { logRecord } from '@triplyetl/etl/debug'


const contentAnalysisTypeSource  = Source.url('https://raw.githubusercontent.com/odissei-data/vocabularies/main/mcal/ContentAnalysisType.ttl')
const researchQuestionTypeSource = Source.url('https://raw.githubusercontent.com/odissei-data/vocabularies/refs/heads/main/mcal/ResearchQuestionType.ttl')

// Declare prefixes.
const prefix_odissei = Iri('https://w3id.org/odissei/')
const prefix_base = prefix_odissei.concat('ns/mcal/')
const prefix_cv_base = prefix_odissei.concat('cv/')

const prefix = {
  orcid: Iri('https://orcid.org/'),
  issn: Iri('https://portal.issn.org/resource/ISSN/'),
  journal: prefix_base.concat('id/j/'),
  article: prefix_base.concat('id/a/'),
  data: prefix_base.concat('data/'),
  graph: prefix_base.concat('graph/'),
  mcal: prefix_base.concat('schema/'),
  cat: prefix_cv_base.concat('contentAnalysisType/v0.1/'),
  cf: prefix_cv_base.concat('contentFeature/v0.1/'),
  rqt: prefix_cv_base.concat('researchQuestionType/v0.1/'),
}

const mcal = {
  /**
   * Properties defined by MCAL because we could not 
   * find an awesome property somewhere else...
   */
  comparativeStudy: iri(prefix.mcal, 'comparativeStudy'),
  contentFeatureConcept: iri(prefix.mcal, 'contentFeatureConcept'),
  contentFeature: iri(prefix.mcal, 'contentFeature'),  // link to skos:Concept version of string in contentFeatureConcept
  contentAnalysisType: iri(prefix.mcal, 'contentAnalysisType'),
  contentAnalysisTypeAutomated: iri(prefix.mcal, 'contentAnalysisTypeAutomated'),
  dataAvailableType: iri(prefix.mcal, 'dataAvailableType'),
  dataAvailableLink: iri(prefix.mcal, 'dataAvailableLink'),  
  fair: iri(prefix.mcal, 'fair'),
  material: iri(prefix.mcal, 'material'),
  openAccess: iri(prefix.mcal, 'openAccess'),
  preRegistered: iri(prefix.mcal, 'preRegistered'),
  relevantForMCAL: iri(prefix.mcal, 'relevantForMcal'),
  reliability: iri(prefix.mcal, 'reliability'),
  reliabilityType: iri(prefix.mcal, 'reliabilityType'),
  researchQuestion: iri(prefix.mcal, 'researchQuestion'),
  researchQuestionType: iri(prefix.mcal, 'researchQuestionType')  
}

const MCALentory = 'https://docs.google.com/spreadsheets/d/1x1mIYrqK9lCd3E2vzDS9y3Q99tfgmXAu9pieTbdrF7A'
const MCALentoryTab = Source.url(MCALentory + '/export?gid=1405384607')

const destination = {
  defaultGraph: prefix.graph.concat('mcalentory'),
  account: process.env.USER ?? "odissei",
  prefixes: prefix, 
  dataset:
    Etl.environment === environments.Acceptance
      ? 'mcal-acceptance'
      : Etl.environment === environments.Testing
        ? 'mcal-testing'
        : 'mcal'
}

const getRdf = async (url: string) => {
  const ctx = new Context(new Etl())
  await loadRdf(Source.TriplyDb.rdf(destination.account, destination.dataset, {graphs: [url]}))(ctx, () => Promise.resolve())
  return ctx.store.getQuads({})
}


export default async function (): Promise<Etl> {
  const etl = new Etl(destination)
  await etl.copySource(researchQuestionTypeSource, Destination.TriplyDb.rdf(destination.account, destination.dataset, { defaultGraph: prefix.rqt}))
  await etl.copySource(contentAnalysisTypeSource,  Destination.TriplyDb.rdf(destination.account, destination.dataset, { defaultGraph: prefix.cat}))

  const cat_quads =await getRdf("https://w3id.org/odissei/cv/contentAnalysisType/v0.1/")
  const rq_quads = await getRdf("https://w3id.org/odissei/cv/researchQuestionType/v0.1/")
  const cf_quads = await getRdf("https://w3id.org/odissei/cv/contentFeature/v0.1/")

  etl.use(
    // fromCsv(Source.file(['../mcal-cleaning/Data/Mcalentory.csv'])),
    // fromCsv(Source.TriplyDb.asset(destination.account, destination.dataset, {name: 'Mcalentory.csv'})),
    fromXlsx(MCALentoryTab),
    
    // logRecord(),
    addIri({ // Generate IRI for article, maybe use DOI if available?
      prefix: prefix.article,
      content: 'articleID',
      key: '_article'
    }),
    addIri({ // Generate IRI for journal, is there a persistant ID for journals?
      prefix: prefix.journal,
      content: 'journalID',
      key: '_journal'
    }),
    when(
      context => context.getString('orcid') != 'NA',
      split({
        content: 'orcid',
        separator: ',',
        key: '_orcids'
      }),
      triple('_article', dct.creator, iris(prefix.orcid, '_orcids'))
    ),
    when(
      context => context.getString('cf') != 'NA', // cf = simplified contentFeature column
      split({
        content: 'cf',
        separator: ',',
        key: '_cfs'
      }),
      custom.change({
        key: '_cfs',
        type: 'unknown',
        change: value => {
          return (value as any).map((value:string) => {
            switch(value) { 
              case '?': return 'CFE0';
              case 'actor visibility': return 'CFE2';
              case 'age': return 'CFE4';
              case 'anger': return 'CFE3';
              case 'association actors with issues': return 'CFE1';
              case 'associative framing': return 'CFE32';
              case 'attention for actors': return 'CFE2';
              case 'attention': return 'CFE2';
              case 'authoritativeness': return 'CFE23';
              case 'commercial characteristics': return 'CFE70';
              case 'concept visibility': return 'CFE1';
              case 'conflict framing': return 'CFE32';
              case 'date': return 'CFE4';
              case 'diversity': return 'CFE4';
              case 'document similarity': return 'CFE4';
              case 'domesticity': return 'CFE4';
              case 'entertainment coverage': return 'CFE4';
              case 'episodic and thematic framing': return 'CFE32';
              case 'episodic vs. thematic framing': return 'CFE32';
              case 'ethical and political contexts': return 'CFE4';
              case 'ethnic stereotypes?': return 'CFE32';
              case 'evaluation': return 'CFE2';
              case 'evaluations': return 'CFE3';
              case 'events': return 'CFE4';
              case 'frames': return 'CFE32';
              case 'framing': return 'CFE32';
              case 'generic frame': return 'CFE32';
              case 'generic frames': return 'CFE32'
              case 'genre': return 'CFE4';
              case 'humour relatedness': return 'CFE70';
              case 'identification features': return 'CFE4';
              case 'information availability': return 'CFE4';
              case 'interactivity': return 'CFE4';
              case 'issue attention': return 'CFE1';
              case 'issue communication': return 'CFE1';
              case 'issue developments': return 'CFE1';
              case 'issue position': return 'CFE1';
              case 'issue salience': return 'CFE1'
              case 'issue-specific frames': return 'CFE32';
              case 'journalistic characteristics': return 'CFE5';
              case 'leadership traits': return 'CFE2';
              case 'linguistic style': return 'CFE4';
              case 'media agenda diversity': return 'CFE4';
              case 'mertonian imperatives about science': return 'CFE32';
              case 'naming': return 'CFE2';
              case 'narrative': return 'CFE4';
              case 'negative attention': return 'CFE3';
              case 'negative campaigning': return 'CFE32';
              case 'news factors': return 'CFE4';
              case 'news topics': return 'CFE4';
              case 'news values': return 'CFE4';
              case 'non-verbal behavior': return 'CFE23';
              case 'nudity': return 'CFE4';
              case 'number of notifications': return 'CFE4';
              case 'other: brand placement': return 'CFE70';
              case 'other: communication strategies': return 'CFE23';
              case 'other: content overlap': return 'CFE4';
              case 'other: formal features of public service advertisements': return 'CFE70';
              case 'other: humour complexity': return 'CFE70';
              case 'other: journalistic references to the facebook ad library': return 'CFE4';
              case 'other: main topic of the news story': return 'CFE4';
              case 'other: news content': return 'CFE4';
              case 'other: news values': return 'CFE4';
              case 'other: newspaper position and ad characteristics': return 'CFE4';
              case 'other: objectivity': return 'CFE4';
              case 'other: political informaton': return 'CFE1';
              case 'other: presence of real-time marketing techniques': return 'CFE70';
              case 'other: product placement disclosure appearances': return 'CFE70';
              case 'other: retrieval cues': return 'CFE70';
              case 'other: sensationalism in storytelling': return 'CFE4';
              case 'other: sensationalist news features': return 'CFE4';
              case 'other: technology': return 'CFE4';
              case 'party positions': return 'CFE1';
              case 'party salience': return 'CFE2'
              case 'political information supply': return 'CFE1';
              case 'political personalities': return 'CFE2';
              case 'populism': return 'CFE23';
              case 'populist communication frames and frame elements': return 'CFE32';
              case 'populist communication': return 'CFE23';
              case 'populist content': return 'CFE23';
              case 'populist elements': return 'CFE23';
              case 'populist style': return 'CFE23';
              case 'preclearance policies': return 'CFE4';
              case 'presentation of social roles': return 'CFE23';
              case 'prevention vs. repressive framing': return 'CFE32';
              case 'primary actor': return 'CFE2';
              case 'product categories': return 'CFE70';
              case 'product characteristics': return 'CFE70';
              case 'prominence': return 'CFE2';
              case 'real-world developments': return 'CFE1';
              case 'sentiment': return 'CFE3';
              case 'shaming': return 'CFE3';
              case 'strategy framing': return 'CFE32';
              case 'subjectivity tone': return 'CFE3';
              case 'success and failure': return 'CFE3';
              case 'support and criticism': return 'CFE3';
              case 'symbolic framing': return 'CFE32';
              case 'tone': return 'CFE3';
              case 'topics': return 'CFE4';
              case 'type of source': return 'CFE4';
              case 'type': return 'CFE4';
              case 'types of news': return 'CFE4';
              case 'uncertainty in economic news': return 'CFE32';
              case 'valance framing': return 'CFE32';
              case 'valence': return 'CFE3';
              case 'visibility actors': return 'CFE2';
              case 'visibility and framing  of new political parties': return 'CFE32';
              case 'visibility': return 'CFE2';
              case 'visual self-presentation': return 'CFE32';
              default:
                console.error(value); // process.exit(1);
                return 'CFE0'
            }
          })
        }
      }),
      triple('_article', iri(prefix.mcal, str('contentFeatureConcept')), iris(prefix.cf, '_cfs'))
    ),
    when(
      context => context.getString('contentAnalysisType') != 'NA',
      split({
        content: 'contentAnalysisType',
        separator: ',',
        key: '_contentAnalysisTypes'
      }),
      custom.change({
        key: '_contentAnalysisTypes',
        type: 'unknown',
        change: value => {
          return (value as any).map((value:string) => {
            switch(value) {
              case '?': return 'CAT0';
              case 'Other, please describe': return 'CAT0';
              case 'Qualitative analysis': return 'CAT1';
              case 'Qualitative coding': return 'CAT1'; // to be checked with MCAL team
              case 'Quantitative analysis': return 'CAT2';
              case "Quantitative analysis with manual coding": return 'CAT3';
              case 'Automated analysis': return 'CAT4';
              case 'Associative framing': return 'CAT5';
              case 'Symbolic framing': return 'CAT6';
              case 'Concept visibility': return 'CAT7';

              default: return value;
            }
          })
        }
      }),
      triple('_article', iri(prefix.mcal, str('contentAnalysisType')), iris(prefix.cat, '_contentAnalysisTypes'))
    ), 
    when(
      context => context.getString('rqType') != 'NA',
      split({
        content: 'rqType',
        separator: ',',
        key: '_rqTypes'
      }),
      custom.change({
        key: '_rqTypes',
        type: 'unknown',
        change: value => {
          return (value as any).map((value:string) => {
            switch(value) {
              case 'descriptive': return 'RQT1';
              case 'explaining media content': return 'RQT2';
              case 'effects on citizens': return 'RQT3';
              case 'effects on policy/politics': return 'RQT4';
              case 'effects on politics': return 'RQT4';
              case 'effects on companies': return 'RQT5';
              case 'others, namely...': return 'RQT0';
              default: return value;
            }
          })
        }
      }),
      triple('_article', iri(prefix.mcal, str('researchQuestionType')), iris(prefix.rqt, '_rqTypes'))
    ),
    when(
      context => context.isNotEmpty('researchQuestion'),
      triple('_article', mcal.researchQuestion, 'researchQuestion')
    ),
    when(
      context=> context.getString('material') != 'NA',
      split({
        content: 'material',
        separator: ',',
        key: '_materials'
      }),
      triple('_article', mcal.material, '_materials')
    ),
    when(
      context=> context.getString('countries') != 'NA',
      split({
        content: 'countries',
        separator: ',',
        key: '_countries'
      }),
      triple('_article', dct.spatial, '_countries')
    ),
    when(
      context=> context.getString('dataAvailableType') != 'NA',
      split({
        content: 'dataAvailableType',
        separator: ',',
        key: '_dataAvailableTypes'
      }),
      triple('_article', mcal.dataAvailableType, '_dataAvailableTypes')
    ),
    when(
      context=> context.getString('dataAvailableLink') != 'NA',
      triple('_article', mcal.dataAvailableLink, 'dataAvailableLink')
    ),
    when(
      context => context.getString('doi') != 'NA',
      triple('_article', dct.relation, iri('doi'))
    ),
    when(
      context => context.getString('issn') != 'NA',
      triple('_journal', bibo.issn, iri(prefix.issn, 'issn'))
    ),
    custom.change({
      key: 'relevant', 
      type: 'string',
      change: value => { 
        switch(value) { 
          case 'yes': return true;
          case 'Yes': return true;
          default: return false
        }}}), 
    when(
      context=> context.getString('reliabilityType') != 'NA',
      lowercase({
        content: 'reliabilityType',
        key: '_reliabilityType'
      }),
      split({
        content: '_reliabilityType',
        separator: ',',
        key: '_reliabilityTypes'
      }),
      triple('_article', mcal.reliabilityType, '_reliabilityTypes')
    ),

    pairs('_article',
      [a, bibo.AcademicArticle],
      [dct.title, 'title'],
      [dct.isPartOf, '_journal'],
      [dct.date, 'publicationDate'],
      [dct.hasVersion, iri('correspondingArticle')],
      [dct.temporal, 'period'] ,
      [iri(prefix.mcal, str('relevantForMCAL')),'relevant'],
      [iri(prefix.mcal, str('comparativeStudy')), 'comparativeStudy'],
      [iri(prefix.mcal, str('reliability')), 'reliability'],
      [iri(prefix.mcal, str('contentAnalysisTypeAutomated')), 'contentAnalysisTypeAutomated'],
      [iri(prefix.mcal, str('contentFeature')), 'contentFeatures'],
      [iri(prefix.mcal, str('fair')), 'fair'],
      [iri(prefix.mcal, str('preRegistered')),'preRegistered'],
      [iri(prefix.mcal, str('openAccess')), 'openAccess']
    ),
    pairs('_journal',
      [a, bibo.Journal],
      [dct.title, 'journal']
    ),

    async (ctx, next) => {
      ctx.store.addQuads(cat_quads)
      ctx.store.addQuads(rq_quads)
      ctx.store.addQuads(cf_quads)
      return await next()
    },
    validate(Source.file('static/model.trig'), {terminateOn:"Violation"}),
    toTriplyDb(destination),
  )
  return etl
}
